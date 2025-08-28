
import datetime
import json

import os


import time
import traceback
import uuid

from contextlib import asynccontextmanager
from datetime import datetime
from typing import Dict, List, Optional, Tuple, TypeVar, Union, Generic
from dotenv import load_dotenv
from fastapi import (
    FastAPI,
    HTTPException,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import  StreamingResponse
from mcp import ClientSession
from mcp.client.sse import sse_client
from openai import AsyncOpenAI
from pydantic import BaseModel

T = TypeVar('T')


# Initialize FastAPI app with lifespan management
@asynccontextmanager
async def lifespan(app: FastAPI):
    global mcp_client
    load_dotenv()
    
    # Initialize MCP client if configured
    model_name = os.getenv("CLIENT_MODEL")
    base_url = os.getenv("BASE_URL")
    api_key = os.getenv("API_KEY")
    if model_name and base_url and api_key:
        server_urls = ["http://127.0.0.1:8888/mcp"]
        mcp_client = MCPClient(
            model_name=model_name,
            base_url=base_url,
            api_key=api_key,
            server_urls=server_urls,
            timeout=9999999
        )
        await mcp_client.initialize_sessions()
    
    
    
    yield
    
    # Cleanup
    if mcp_client:
        await mcp_client.cleanup()

class QueryRequest(BaseModel):
    query: str
    baseurl: str = 'http://172.23.96.54:8000'
class DateTimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime):
            return obj.isoformat()
        elif isinstance(obj, (datetime.date, datetime.time)):
            return obj.isoformat()
        return super().default(obj)
    
# 添加新的数据模型
class ExecutionTrace(BaseModel):
    timestamp: datetime
    step_type: str  # "tool_call", "llm_call", "decision", "error"
    details: dict
    duration: float
    status: str
    tokens_used: Optional[int] = None

class PerformanceMetrics(BaseModel):
    total_tokens: int = 0
    api_calls: int = 0
    total_duration: float = 0
    tool_usage_count: Dict[str, int] = {}
def get_tool_summary(tool_name: str, args: dict, result: str = None, error: str = None):
    """生成单个工具执行的摘要"""
    summary = {
        "tool_name": tool_name,
        "args": args,
        "timestamp": datetime.now().isoformat(),
    }
    if result:
        summary["result"] = result
    if error:
        summary["error"] = error
    return summary
# 添加轨迹收集器类
class TraceCollector:
    def __init__(self, session_id: str):
        self.session_id = session_id
        self.traces: List[ExecutionTrace] = []
        self.metrics = PerformanceMetrics()
        self.start_time = datetime.now()
        
    def add_trace(self, step_type: str, details: dict, duration: float, status: str, tokens: Optional[int] = None):
        trace = ExecutionTrace(
            timestamp=datetime.now(),
            step_type=step_type,
            details=details,
            duration=duration,
            status=status,
            tokens_used=tokens
        )
        self.traces.append(trace)
        
        # 更新性能指标
        if tokens:
            self.metrics.total_tokens += tokens
        if step_type == "tool_call":
            tool_name = details.get("tool_name", "unknown")
            self.metrics.tool_usage_count[tool_name] = self.metrics.tool_usage_count.get(tool_name, 0) + 1
        self.metrics.api_calls += 1
        self.metrics.total_duration += duration



app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Models

class QueryResult(BaseModel):
    test_id: str
    result: Optional[str] = None
    status: str  # "pending" or "completed"




# MCP Client class
class MCPClient:
    def __init__(self, model_name: str, base_url: str, api_key: str, server_urls: List[str], timeout: int):
        self.model_name = model_name
        self.server_urls = server_urls
        self.sessions = {}
        self.tool_mapping = {}
        self.timeout = timeout
        self.client = AsyncOpenAI(base_url=base_url, api_key=api_key, timeout=self.timeout)

        self.trace_collectors: Dict[str, TraceCollector] = {}
    def start_trace_collection(self, session_id: str):
        self.trace_collectors[session_id] = TraceCollector(session_id)
        return self.trace_collectors[session_id]
    async def initialize_sessions(self):
        for i, server_url in enumerate(self.server_urls):
            server_id = f"server{i}"
            streams_context = sse_client(url=server_url)
            streams = await streams_context.__aenter__()
            session_context = ClientSession(*streams)
            session = await session_context.__aenter__()
            await session.initialize()
            self.sessions[server_id] = (session, session_context, streams_context)
            response = await session.list_tools()
            for tool in response.tools:
                prefixed_name = f"{server_id}_{tool.name}"
                self.tool_mapping[prefixed_name] = (session, tool.name)
            
    async def cleanup(self):
        for server_id, (session, session_context, streams_context) in self.sessions.items():
            await session_context.__aexit__(None, None, None)
            await streams_context.__aexit__(None, None, None)
@app.post("/chat")
async def chat_endpoint(request: QueryRequest):
    """聊天端点，处理用户查询并返回流式响应"""
    global mcp_client
    if not mcp_client:
        raise HTTPException(status_code=500, detail="MCP client not initialized")
    
    session_id = str(uuid.uuid4())
    trace_collector = mcp_client.start_trace_collection(session_id)
    
    async def event_stream():
        try:
            start_time = time.time()
            
            def get_step_summary(step_type: str, details: dict, duration: float = 0):
                """生成当前步骤的摘要"""
                return {
                    "type": step_type,
                    "timestamp": datetime.now().isoformat(),
                    "details": details,
                    "duration": duration
                }

            def get_final_summary():
                """生成完整会话摘要，包含性能指标"""
                end_time = time.time()
                
                # 计算LLM调用的token消耗
                llm_tokens = sum(
                    trace.tokens_used for trace in trace_collector.traces 
                    if trace.step_type == "llm_call" and trace.tokens_used is not None
                )
                
                # 计算总工具调用次数
                tool_calls = sum(
                    1 for trace in trace_collector.traces 
                    if trace.step_type == "tool_call"
                )
                
                return {
                    "session_id": session_id,
                    "total_duration": end_time - start_time,
                    "performance_metrics": {
                        "total_tokens": llm_tokens,
                        "token_cost": llm_tokens * 0.001,
                        "tool_calls": tool_calls,
                        "average_tool_latency": (
                            sum(t.duration for t in trace_collector.traces if t.step_type == "tool_call") / 
                            tool_calls if tool_calls > 0 else 0
                        )
                    },
                    "traces": [t.dict() for t in trace_collector.traces]
                }
            # 记录初始查询
            query_summary = get_step_summary("query", {"query": request.query})
            yield f"data: [STEP]{json.dumps(query_summary, ensure_ascii=False)}\n\n"
            messages = [
                {
                    "role": "user",
                    "content": (
                        "You are an advanced assistant equipped with tools. "
                        "When given a user request, you MUST follow the ReAct framework in a strict loop:\n\n"
                        "Thought: (reason about what you need to do next, or whether you have the final answer)\n"
                        "Action: (the tool to call, formatted exactly as a JSON object with 'tool_name' and 'arguments')\n"
                        "Observation: (the result returned by the tool)\n\n"
                        "Repeat the loop until your Thought concludes the request is fully satisfied. "
                        "Once satisfied, write \"Final Answer: <your concise response>\" and stop.\n"
                        "Under no circumstances should you produce code blocks or markdown inside Thought/Action/Observation lines."
                    )
                },
                {
                    "role": "user",
                    "content": request.query   # 这里放真正的用户问题
                }
            ]
            
            # 收集可用工具
            available_tools = []
            for server_id, (session, _, _) in mcp_client.sessions.items():
                tool_start = time.time()
                try:
                    response = await session.list_tools()
                    for tool in response.tools:
                        prefixed_name = f"{server_id}_{tool.name}"
                        available_tools.append({
                            "type": "function",
                            "function": {
                                "name": prefixed_name,
                                "description": tool.description,
                                "parameters": tool.inputSchema,
                            },
                        })
                    
                    tool_discovery_summary = get_step_summary(
                        "tool_discovery",
                        {"server": server_id, "tools": [t.name for t in response.tools]},
                        time.time() - tool_start
                    )
                    yield f"data: [STEP]{json.dumps(tool_discovery_summary, ensure_ascii=False)}\n\n"
                    
                except Exception as e:
                    error_summary = get_step_summary(
                        "tool_discovery_error",
                        {"server": server_id, "error": str(e)},
                        time.time() - tool_start
                    )
                    yield f"data: 工具发现失败: {str(e)}\n\n"
                    yield f"data: [STEP]{json.dumps(error_summary, ensure_ascii=False)}\n\n"

            while True:
                llm_start = time.time()
                try:
                    response = await mcp_client.client.chat.completions.create(
                        model=mcp_client.model_name,
                        messages=messages,
                        tools=available_tools,
                    )

                    llm_summary = get_step_summary(
                        "llm_call",
                        {
                            "input": messages[-1],
                            "output": response.choices[0].message.dict(),
                            "tokens": response.usage.total_tokens
                        },
                        time.time() - llm_start
                    )
                    yield f"data: [STEP]{json.dumps(llm_summary, ensure_ascii=False)}\n\n"
                    
                except Exception as e:
                    error_summary = get_step_summary(
                        "llm_error",
                        {"error": str(e), "input": messages[-1]},
                        time.time() - llm_start
                    )
                    yield f"data: LLM调用失败: {str(e)}\n\n"
                    yield f"data: [STEP]{json.dumps(error_summary, ensure_ascii=False)}\n\n"
                    return

                message = response.choices[0].message
                trace_collector.add_trace(
                            "llm_call",
                            {
                                "input": messages[-1],
                                "output": response.choices[0].message.dict()
                            },
                            time.time() - llm_start,
                            "success",
                            tokens=response.usage.total_tokens  # 添加token计数
                        )
                if message.content:
                    yield f"data: {message.content}\n\n"

                if not message.tool_calls:
                    break

                for tool_call in message.tool_calls:
                    tool_start_time = time.time()
                    prefixed_name = tool_call.function.name
                    
                    if prefixed_name not in mcp_client.tool_mapping:
                        error_summary = get_step_summary(
                            "tool_not_found",
                            {"tool": prefixed_name},
                            0
                        )
                        yield f"data: 工具 {prefixed_name} 未找到\n\n"
                        yield f"data: [STEP]{json.dumps(error_summary, ensure_ascii=False)}\n\n"
                        continue

                    session, original_tool_name = mcp_client.tool_mapping[prefixed_name]
                    tool_args = json.loads(tool_call.function.arguments)
                    
                    try:
                        result = await session.call_tool(original_tool_name, tool_args)
                        
                        tool_summary = get_step_summary(
                            "tool_call",
                            {
                                "tool": prefixed_name,
                                "args": tool_args,
                                "result": str(result.content)
                            },
                            time.time() - tool_start_time
                        )
                        yield f"data: [调用工具 {prefixed_name} 参数: {tool_args}]\n\n"
                        yield f"data: 工具结果: {str(result.content)}\n\n"
                        yield f"data: [STEP]{json.dumps(tool_summary, ensure_ascii=False)}\n\n"
                        trace_collector.add_trace(
                            "tool_call",
                            {
                                "tool": prefixed_name,
                                "args": tool_args,
                                "result": str(result.content)
                            },
                            time.time() - tool_start_time,
                            "success"
                        )
                    except Exception as e:
                        error_summary = get_step_summary(
                            "tool_error",
                            {
                                "tool": prefixed_name,
                                "args": tool_args,
                                "error": str(e),
                                "traceback": traceback.format_exc()
                            },
                            time.time() - tool_start_time
                        )
                        error_msg = f"调用工具 {original_tool_name} 出错：{str(e)}"
                        yield f"data: {error_msg}\n\n"
                        yield f"data: [STEP]{json.dumps(error_summary, ensure_ascii=False)}\n\n"
                        continue

                    messages.extend([
                        {
                            "role": "assistant",
                            "tool_calls": [{
                                "id": tool_call.id,
                                "type": "function",
                                "function": {"name": prefixed_name, "arguments": json.dumps(tool_args)},
                            }],
                        },
                        {"role": "tool", "tool_call_id": tool_call.id, "content": str(result.content)},
                    ])

            # 会话结束，输出完整分析数据
            final_summary = get_final_summary()
            yield f"data: [FINAL]{json.dumps(final_summary, ensure_ascii=False, cls=DateTimeEncoder)}\n\n"

        except Exception as e:
            error_summary = get_step_summary(
                "session_error",
                {
                    "error": str(e),
                    "traceback": traceback.format_exc()
                },
                time.time() - start_time
            )
            yield f"data: 会话执行错误: {str(e)}\n\n"
            yield f"data: [STEP]{json.dumps(error_summary, ensure_ascii=False)}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)