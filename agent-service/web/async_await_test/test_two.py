"""
    测试协程同步效果
"""
import asyncio


async def fun(name, delay):
    print(f"任务{name}开始")
    await asyncio.sleep(delay)
    print(f"任务{name}完成")
    return f"任务{name}结果"

# async def main():
#     await fun("A", 1)
#     await fun("B", 1)

# async def main():
#     task1 = asyncio.create_task(fun("A", 1))
#     task2 = asyncio.create_task(fun("B", 1))
#
#     print("asyncio执行")
#     results = await asyncio.gather(task1, task2)
#
#     print(results)

async def main():
    print("asyncio执行")
    """
        gather 会将协程对象（由async定义的函数就是一个协程对象）注册成一个 task
    """
    results = await asyncio.gather(fun("A", 1), fun("B", 1))

    print(results)
if __name__ == '__main__':
    asyncio.run(main())