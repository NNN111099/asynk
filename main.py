# import time

# def download():
#     print("Загрузка началась,,,")
#     time.sleep(3)
#     print("загрузка завершена")

# def main():
#     download()
#     print("Дальше код выполнияется после загрузки")

# main()

# import threading
# import time

# def download(name):
#     print(f"{name} начал загруку")
#     time.sleep(3)
#     print(f"{name} загрузил файл")

# t1 = threading.Thread(target=download, args = ("Поток 1",))
# t2 = threading.Thread(target=download, args = ("Поток 2",))

# t1.start()
# t2.start()

# t1.join()
# t2.join()

# print("Все загрузки завершены")


import asyncio

async def download(name):
    print(f"{name} начал загрузку ...")
    await asyncio.sleep(3)
    print(f"{name} загрузил файл")

async def main():
    await asyncio.gather(
        download("Задача 1"),
        download("Задача 2")
    )
asyncio.run(main())