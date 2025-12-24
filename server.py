import asyncio
import json
import base64
import uuid
import time
from collections import defaultdict, deque

HOST = "0.0.0.0"
PORT = 12345

# Параметры
MSG_RATE_LIMIT = 5      # сообщений
RATE_PERIOD = 3         # секунд

class Client:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.name = None
        self.addr = writer.get_extra_info('peername')
        self.rooms = set()
        self.last_messages = deque()  # timestamps for rate limiting
        self.alive = True

    async def send_json(self, obj):
        data = (json.dumps(obj, ensure_ascii=False) + "\n").encode()
        self.writer.write(data)
        await self.writer.drain()

class ChatServer:
    def __init__(self):
        self.clients = {}  # name -> Client
        self.waiting = set()  # clients that connected but not auth
        self.rooms = defaultdict(set)  # room -> set(names)
        self.file_buffers = {}  # fileid -> dict(meta, chunks_count, bytes_received)

    async def handle_client(self, reader, writer):
        client = Client(reader, writer)
        self.waiting.add(client)
        try:
            await client.send_json({"type":"ok","msg":"Welcome! Send auth: {type:'auth',name:'yourname'}"})
            # read lines
            while not reader.at_eof() and client.alive:
                line = await reader.readline()
                if not line:
                    break
                try:
                    msg = json.loads(line.decode())
                except Exception:
                    await client.send_json({"type":"error","msg":"Invalid JSON"})
                    continue
                await self.process_message(client, msg)
        except Exception as e:
            print("Exception client loop:", e)
        finally:
            await self.disconnect_client(client)

    async def process_message(self, client: Client, msg: dict):
        t = msg.get("type")
        if t == "auth":
            await self.handle_auth(client, msg)
            return
        if client.name is None:
            await client.send_json({"type":"error","msg":"Authenticate first"})
            return

        now = time.time()
        client.last_messages.append(now)
        while client.last_messages and client.last_messages[0] < now - RATE_PERIOD:
            client.last_messages.popleft()
        if len(client.last_messages) > MSG_RATE_LIMIT:
            await client.send_json({"type":"error","msg":"rate_limited"})
            return

        if t == "join":
            room = msg.get("room")
            self.rooms[room].add(client.name)
            client.rooms.add(room)
            await client.send_json({"type":"ok","msg":f"joined {room}"})
            await self.broadcast_room(room, {"type":"msg","from":"_server","room":room,"text":f"{client.name} joined"})
        elif t == "leave":
            room = msg.get("room")
            if room in client.rooms:
                client.rooms.remove(room)
                self.rooms[room].discard(client.name)
                await client.send_json({"type":"ok","msg":f"left {room}"})
        elif t == "msg":
            room = msg.get("room")
            text = msg.get("text","")
            if room not in client.rooms:
                await client.send_json({"type":"error","msg":"not_in_room"})
                return
            payload = {"type":"msg","from":client.name,"room":room,"text":text,"ts":time.time()}
            await self.broadcast_room(room, payload)
        elif t == "pm":
            to = msg.get("to")
            text = msg.get("text","")
            if to not in self.clients:
                await client.send_json({"type":"error","msg":"user_not_found"})
                return
            await self.clients[to].send_json({"type":"pm","from":client.name,"text":text,"ts":time.time()})
            await client.send_json({"type":"ok","msg":"pm_sent"})
        elif t == "rooms":
            await client.send_json({"type":"ok","rooms":list(self.rooms.keys())})
        elif t == "who":
            room = msg.get("room")
            await client.send_json({"type":"ok","users": list(self.rooms.get(room,[]))})
        elif t == "ping":
            await client.send_json({"type":"pong"})
        elif t == "sendfile_start":
            room = msg.get("room")
            filename = msg.get("filename")
            size = msg.get("size",0)
            if room not in client.rooms:
                await client.send_json({"type":"error","msg":"not_in_room"})
                return
            fid = str(uuid.uuid4())
            self.file_buffers[fid] = {"from":client.name,"room":room,"filename":filename,"size":size,"bytes":0,"chunks":[]}
            # announce to room
            await self.broadcast_room(room, {"type":"file_offer","from":client.name,"room":room,"filename":filename,"id":fid,"size":size})
            await client.send_json({"type":"ok","id":fid})
        elif t == "sendfile_chunk":
            fid = msg.get("id")
            chunk_b64 = msg.get("chunk")
            if fid not in self.file_buffers:
                await client.send_json({"type":"error","msg":"unknown_file_id"})
                return
            b = base64.b64decode(chunk_b64.encode())
            buf = self.file_buffers[fid]
            buf["chunks"].append(b)
            buf["bytes"] += len(b)
            # forward chunk to room members (as file_chunk)
            await self.broadcast_room(buf["room"], {"type":"file_chunk","id":fid,"chunk":chunk_b64})
        elif t == "sendfile_end":
            fid = msg.get("id")
            if fid not in self.file_buffers:
                await client.send_json({"type":"error","msg":"unknown_file_id"})
                return
            buf = self.file_buffers.pop(fid)
            await self.broadcast_room(buf["room"], {"type":"file_complete","id":fid})
            await client.send_json({"type":"ok","msg":"file_sent"})
        else:
            await client.send_json({"type":"error","msg":"unknown_type"})

    async def handle_auth(self, client: Client, msg: dict):
        name = msg.get("name")
        if not name:
            await client.send_json({"type":"error","msg":"no_name"})
            return
        if name in self.clients:
            await client.send_json({"type":"error","msg":"name_taken"})
            return
        client.name = name
        self.clients[name] = client
        if client in self.waiting:
            self.waiting.remove(client)
        await client.send_json({"type":"ok","msg":f"authenticated as {name}"})
        print(f"{name} connected from {client.addr}")

    async def broadcast_room(self, room, payload):
        names = list(self.rooms.get(room,[]))
        for n in names:
            c = self.clients.get(n)
            if c:
                try:
                    await c.send_json(payload)
                except Exception:
                    pass

    async def disconnect_client(self, client: Client):
        # cleanup
        client.alive = False
        if client.name:
            print(f"disconnect {client.name}")
            # remove from rooms
            for r in list(client.rooms):
                self.rooms[r].discard(client.name)
                await self.broadcast_room(r, {"type":"msg","from":"_server","room":r,"text":f"{client.name} left"})
            self.clients.pop(client.name, None)
        else:
            print("anonymous disconnect", client.addr)
        try:
            client.writer.close()
            await client.writer.wait_closed()
        except Exception:
            pass

async def main():
    srv = ChatServer()
    server = await asyncio.start_server(srv.handle_client, HOST, PORT)
    addr = server.sockets[0].getsockname()
    print(f"Server started on {addr}")
    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Server stopped")
