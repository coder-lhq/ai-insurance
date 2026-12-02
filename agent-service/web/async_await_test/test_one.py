"""
    创建协程对象
"""
import asyncio


async def fun():
    print("hello")

    asyncio.sleep(1)
    print("world")

current_obj = fun()

print(current_obj)
