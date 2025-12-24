import asyncio
import json
import sys
import base64
import os
import time
import aiofiles if False else None 
import base64
import asyncio

HOST = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 12345

DOWNLOAD_DIR = "downloads"
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

async def send_json(writer: asyncio.StreamWriter, obj):
    writer.write((json.dumps(obj, ensure_ascii=False) + "\n").encode())
    await writer.drain()

async def read_server(reader: asyncio.StreamReader):
    while not reader.at_eof():
        line = await reader.readline()
        if not line:
            break
        try:
            msg = json.loads(line.decode())
        except Exception:
            print("Received invalid:", line)
            continue
        await handle_server_msg(msg)

async def handle_server_msg(msg):
    t = msg.get("type")
    if t == "msg":
        print(f"[{msg.get('room')}] {msg.get('from')}: {msg.get('text')}")
    elif t == "pm":
        print(f"[PM] {msg.get('from')}: {msg.get('text')}")
    elif t == "ok":
        if "rooms" in msg:
            print("Rooms:", msg["rooms"])
        elif "users" in msg:
            print("Users:", msg["users"])
        else:
            print("[OK]", msg.get("msg"))
    elif t == "error":
        print("[ERROR]", msg.get("msg"))
    elif t == "file_offer":
        print(f"[FILE OFFER] {msg['from']} -> {msg['filename']} (id:{msg['id']}, size:{msg.get('size')})")
        fid = msg['id']
        fname = os.path.join(DOWNLOAD_DIR, f"{fid}_{msg['filename']}")
        open(fname, "wb").close()
        pending_files[fid] = {"path":fname,"chunks":0}
    elif t == "file_chunk":
        fid = msg['id']
        chunk_b64 = msg['chunk']
        data = base64.b64decode(chunk_b64.encode())
        info = pending_files.get(fid)
        if not info:
            print("Received chunk for unknown file", fid)
            return
        with open(info["path"], "ab") as f:
            f.write(data)
        info["chunks"] += 1
    elif t == "file_complete":
        fid = msg['id']
        info = pending_files.pop(fid, None)
        if info:
            print(f"[FILE COMPLETE] saved to {info['path']}")
    elif t == "pong":
        print("[pong]")
    else:
        print("[server]", msg)

async def user_input_loop(writer: asyncio.StreamWriter):
    name = input("Enter name: ").strip()
    await send_json(writer, {"type":"auth","name":name})
    print("Commands: /join room, /leave room, /rooms, /who room, /pm user text, /sendfile room path, /quit")
    while True:
        line = await asyncio.get_event_loop().run_in_executor(None, sys.stdin.readline)
        if not line:
            break
        line = line.rstrip("\n")
        if not line:
            continue
        if line.startswith("/"):
            parts = line.split(" ",2)
            cmd = parts[0]
            if cmd == "/join":
                await send_json(writer, {"type":"join","room":parts[1] if len(parts)>1 else "lobby"})
            elif cmd == "/leave":
                await send_json(writer, {"type":"leave","room":parts[1] if len(parts)>1 else "lobby"})
            elif cmd == "/rooms":
                await send_json(writer, {"type":"rooms"})
            elif cmd == "/who":
                await send_json(writer, {"type":"who","room":parts[1] if len(parts)>1 else "lobby"})
            elif cmd == "/pm":
                if len(parts) < 3:
                    print("Usage: /pm user text")
                else:
                    to = parts[1]; text = parts[2]
                    await send_json(writer, {"type":"pm","to":to,"text":text})
            elif cmd == "/sendfile":
                if len(parts) < 3:
                    print("Usage: /sendfile room /path/to/file")
                else:
                    room = parts[1]; path = parts[2]
                    await send_file(writer, room, path)
            elif cmd == "/quit":
                print("Quitting.")
                writer.close()
                await writer.wait_closed()
                return
            else:
                print("Unknown command", cmd)
        else:
            await send_json(writer, {"type":"msg","room":"lobby","text":line})

async def send_file(writer, room, path):
    if not os.path.exists(path):
        print("File not found:", path); return
    size = os.path.getsize(path)
    filename = os.path.basename(path)
    await send_json(writer, {"type":"sendfile_start","room":room,"filename":filename,"size":size})
    await asyncio.sleep(0.1)
    if not last_ok_id:
        print("Did not receive file id from server yet. Try again.")
        return
    fid = last_ok_id.pop(0)
    CHUNK = 64*1024
    with open(path, "rb") as f:
        while True:
            data = f.read(CHUNK)
            if not data:
                break
            b64 = base64.b64encode(data).decode()
            await send_json(writer, {"type":"sendfile_chunk","id":fid,"chunk":b64})
    await send_json(writer, {"type":"sendfile_end","id":fid})
    print("File sent.")

pending_files = {}
last_ok_id = []

async def main():
    reader, writer = await asyncio.open_connection(HOST, PORT)
    task_read = asyncio.create_task(read_server(reader))
    task_input = asyncio.create_task(user_input_loop(writer))
    await asyncio.wait([task_read, task_input], return_when=asyncio.FIRST_COMPLETED)
    writer.close()
    await writer.wait_closed()

_original_handle = None
async def patched_handle_server_msg(msg):
    t = msg.get("type")
    if t == "ok" and "id" in msg:
        last_ok_id.append(msg["id"])
    await handle_server_msg(msg)

handle_server_msg = patched_handle_server_msg

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Bye")
