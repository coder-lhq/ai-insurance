from fastapi.sse import ServerSentEvent
from langchain.messages import HumanMessage
from langchain_core.messages import AIMessage
from langgraph.graph.state import CompiledStateGraph
from langgraph.stream import CustomTransformer
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.chat_thread.repository import ChatThreadRepository
from app.modules.chat_thread.exceptions import ChatThreadNotFound
from .schema import ChatRequest
from aiostream import stream as astream

from ...agents.schemas import AdditionalInfo


class ChatService:

    def __init__(self, session: AsyncSession, agent: CompiledStateGraph):
        self.agent = agent
        self.repository = ChatThreadRepository(session)

    async def chat_stream(self, user_id: int, request: ChatRequest):
        """实现Agent流式对话的函数"""

        # 1.校验，判断当前thread_id是否属于当前用户
        chat_thread = await self.repository.required_owner(user_id, request.thread_id)
        if not chat_thread:
            # 指定会话不属于当前用户
            raise ChatThreadNotFound()

        # 2.组织消息
        _input = {"messages": [HumanMessage(request.message)]}

        # 3.组织config，实现会话记忆
        config = {"configurable": {"thread_id": request.thread_id}}

        # 4.调用Agent
        stream = await self.agent.astream_events(
            _input,
            config,
            version="v3",
            transformers=[CustomTransformer],
        )

        # 2.2.1.记录AIMessage的ID和引用信息
        final_message_id: str | None = None
        additional_info: AdditionalInfo = {}

        try:
            async for event in stream:
                print(f"event: {event}")
                method = event["method"]
                if method == "messages":
                    data = event["params"]["data"][0]
                    if isinstance(data, AIMessage):
                        yield ServerSentEvent(data=data.text, event="message")
                    elif data.get("delta") and data["delta"].get("text"):
                        yield ServerSentEvent(data=data["delta"]["text"], event="message")
                    elif data.get('event') == 'message-start' and data.get('id'):
                        # 第一个消息片段会传递Message的id
                        final_message_id = data.get('id')
                # 处理 CustomTransformer 抛出来的 custom 事件
                elif method == "custom":
                    custom_data = event["params"]["data"]
                    if custom_data.get("type") == "additional_info":
                        additional_info = custom_data.get("data", {})
                        yield ServerSentEvent(data=custom_data["data"], event="additional_info")

            print("final_message_id======", final_message_id, additional_info, additional_info)
            if final_message_id and additional_info:
                # 将additional_info更新到state中
                await self.agent.aupdate_state(
                    config,
                    {"additional_info": {final_message_id: additional_info}}
                )
        except Exception as e:
            print(f"stream error: {e}")
            yield ServerSentEvent(data=f"ERROR: {str(e)}", event="error")
            raise
        finally:
            yield ServerSentEvent(data="END", event="done")

        # # 5.返回结果
        # async for event in stream:
        #     print(f"event{event}")
        #     method = event['method']
        #     # 判断事件类型，可以是messages、interrupts等等
        #     if method == 'messages':
        #         data = event['params']['data'][0]
        #         if isinstance(data, AIMessage):
        #             yield ServerSentEvent(data=data.text, event="message")
        #         elif data.get('delta') and data['delta'].get('text'):
        #             yield ServerSentEvent(data=data['delta'].get('text'), event="message")
        #
        # yield ServerSentEvent(data="END", event="done")
        # 2.3.只读取消息中的文本增量

