from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from langgraph.graph import StateGraph, START
from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import interrupt, Command, Interrupt
from pydantic import BaseModel
import json

from starlette.middleware.cors import CORSMiddleware

app = FastAPI()

# 新增 CORS 配置
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://127.0.0.1:5500",  # 你的前端服务地址
        "http://localhost:5500",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 状态
class State(BaseModel):
    input: str
    result: str | None = None

# 中断节点
def human_confirm(state: State):
    # 中断 payload，前端用来渲染表单
    answer = interrupt({
        "type": "confirm",
        "message": f"确认要处理：{state.input}？",
        "need": "approved"
    })
    print("answer", answer)
    if answer["approved"]:
        return {"result": f"已同意：{state.input}"}
    return {"result": "已拒绝"}

# 构图
builder = StateGraph(State)
builder.add_node("human_confirm", human_confirm)
builder.add_edge(START, "human_confirm")

checkpointer = MemorySaver()
graph = builder.compile(checkpointer=checkpointer)

# 提交 resume 的请求体
class ResumeReq(BaseModel):
    thread_id: str
    resume: dict

# 启动图 + SSE 流
@app.get("/run")
def run_graph(thread_id: str, user_input: str):
    config = {"configurable": {"thread_id": thread_id}}

    def event_stream():
        try:
            for raw_event in graph.stream_events(
                    {"input": user_input},
                    config=config,
                    version="v3"
            ):
                print("原始event：", raw_event)
                kind = raw_event.get("method")
                params = raw_event.get("params", {})
                if kind == "values":
                    yield f"event: values\n"
                    yield f"data: {json.dumps(params['data'].model_dump(), ensure_ascii=False)}\n\n"

            # 迭代结束之后，主动读取状态快照，判断是否中断！
            snapshot = graph.get_state(config)
            serial_interrupts = []
            for it in snapshot.interrupts:
                if isinstance(it, Interrupt):
                    serial_interrupts.append({
                        "id": it.id,
                        "value": it.value
                    })
            if serial_interrupts:
                payload = {
                    "interrupted": True,
                    "interrupts": serial_interrupts
                }
                yield f"event: interrupt\n"
                yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"

                # 加一条结束标记，前端收到 end 之后主动 close EventSource
                yield f"event: end\n"
                yield f"data: {json.dumps({'msg': '暂停等待用户确认'}, ensure_ascii=False)}\n\n"
            else:
                yield f"event: end\n"
                yield f"data: {json.dumps({'msg': '完成'}, ensure_ascii=False)}\n\n"

        except Exception as e:
            import traceback
            traceback.print_exc()
            err_msg = str(e)
            yield f"event: error\n"
            yield f"data: {json.dumps({'err': err_msg}, ensure_ascii=False)}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")

# 恢复中断：提交 resume
@app.post("/resume")
def resume_graph(req: ResumeReq):
    config = {"configurable": {"thread_id": req.thread_id}}
    res = graph.invoke(Command(resume=req.resume), config=config)
    return res

# 查当前状态（兜底轮询）
@app.get("/state")
def get_state(thread_id: str):
    config = {"configurable": {"thread_id": thread_id}}
    snapshot = graph.get_state(config)
    return {
        "interrupts": snapshot.interrupts,
        "next": snapshot.next,
        "values": snapshot.values
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000)
