from typing import Any, List, Optional
import os

import requests
from openai import OpenAI
import uvicorn
from fastapi import Body, FastAPI
from fastapi_mcp import FastApiMCP
import re
from dotenv import load_dotenv

# 初始化 FastMCP 服务器
# mcp = FastMCP("android_adb")
app = FastAPI()

load_dotenv()  # 加载.env文件

base_url = os.getenv("BASE_URL")
api_key = os.getenv("API_KEY")
client = OpenAI(base_url=base_url, api_key=api_key)
# ADB 常量
ADB_HOST = "127.0.0.1"
ADB_PORT = 5037


@app.post("/tool/search", operation_id="search_internet")
def search_ddg(query: Optional[str] = None) -> str:
    """
    使用DuckDuckGo搜索互联网以获取信息。
    :param query: 搜索的关键词
    :return: 搜索的简要结果
    """
    if not query:
        return "请提供搜索关键词"
    
    try:
        url = "https://api.duckduckgo.com/"
        params = {
            "q": query,
            "format": "json",
            "no_redirect": 1,
            "no_html": 1,
            "skip_disambig": 1
        }
        proxies = {
            "http": "http://127.0.0.1:7890",
            "https": "http://127.0.0.1:7890"
        }
        response = requests.get(url, params=params, proxies=proxies)
        print(response.json())
        data = response.json()
        
        results = []
        
        # 添加直接答案(如果有)
        if data.get("Answer"):
            results.append(f"直接答案: {data['Answer']}")
            
        # 添加摘要(如果有)
        if data.get("AbstractText"):
            results.append(f"摘要: {data['AbstractText']}")
            
        # 处理相关主题
        related_topics = data.get("RelatedTopics", [])
        if related_topics:
            results.append("\n相关主题:")
            for topic in related_topics:
                if isinstance(topic, dict):
                    if "Text" in topic:
                        results.append(f"- {topic['Text']}")
                    elif "Topics" in topic and "Name" in topic:
                        results.append(f"\n{topic['Name']}:")
                        for subtopic in topic["Topics"][:3]:
                            if "Text" in subtopic:
                                results.append(f"- {subtopic['Text']}")
        
        return "\n".join(results) if results else "未找到相关信息"
        
    except Exception as e:
        return f"搜索时出错: {str(e)}"

@app.post("/tool/calculate", operation_id="calculate_expression")
def calculate(expression: str) -> str:
    """
    计算数学表达式的结果。
    :param expression: 数学表达式（如 "2 + 3 * 4"）
    :return: 计算结果
    """
    try:
        result = eval(expression)
        return f"计算结果: {result}"
    except Exception as e:
        return f"计算失败: {str(e)}"
@app.post("/tool/file", operation_id="file_operations")
    
def file_operations(file_path: str, operation: str, content: Optional[str] = None) -> str:
    """
    执行文件操作（读取、写入、追加）。
    :param file_path: 文件路径
    :param operation: 操作类型（"read", "write", "append"）
    :param content: 写入或追加的内容（仅在 "write" 或 "append" 时需要）
    :return: 操作结果
    """
    try:
        if operation == "read":
            with open(file_path, "r", encoding="utf-8") as f:
                return f"文件内容:\n{f.read()}"
        elif operation == "write":
            with open(file_path, "w", encoding="utf-8") as f:
                f.write(content or "")
            return "文件写入成功。"
        elif operation == "append":
            with open(file_path, "a", encoding="utf-8") as f:
                f.write(content or "")
            return "文件追加成功。"
        else:
            return "无效的操作类型。"
    except Exception as e:
        return f"文件操作失败: {str(e)}"
mcp = FastApiMCP(app)
mcp.mount()
# 运行服务器
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8888)