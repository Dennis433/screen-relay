import asyncio
import json
import websockets
from websockets.http11 import Response

hosts = {}
viewers = {}


async def process_request(connection, request):
    # Let plain HTTP requests (like UptimeRobot) get a normal 200 response
    # instead of falling through to the websocket handshake logic.
    if "Upgrade" not in request.headers or request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(200, "OK\n")
    return None  # None = proceed with normal websocket handshake


async def handler(websocket):
    role = None
    host_id = None
    try:
        first_msg = await websocket.recv()
        data = json.loads(first_msg)
        role = data.get("role")
        host_id = data.get("id")

        if not host_id:
            await websocket.close()
            return

        if role == "host":
            hosts[host_id] = websocket
            viewers.setdefault(host_id, set())
            print(f"Host registered: {host_id}")

            async for message in websocket:
                dead = set()
                for v in viewers.get(host_id, set()):
                    try:
                        await v.send(message)
                    except websockets.exceptions.ConnectionClosed:
                        dead.add(v)
                viewers[host_id] -= dead

        elif role == "viewer":
            if host_id not in hosts:
                await websocket.send(json.dumps({"type": "error", "message": "Host not online"}))
                await websocket.close()
                return

            viewers.setdefault(host_id, set()).add(websocket)
            print(f"Viewer connected to host: {host_id}")

            async for message in websocket:
                host_ws = hosts.get(host_id)
                if host_ws:
                    try:
                        await host_ws.send(message)
                    except websockets.exceptions.ConnectionClosed:
                        pass

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if role == "host" and host_id in hosts:
            del hosts[host_id]
            print(f"Host disconnected: {host_id}")
        elif role == "viewer" and host_id in viewers:
            viewers[host_id].discard(websocket)


async def main():
    import os
    port = int(os.environ.get("PORT", 8765))
    async with websockets.serve(handler, "0.0.0.0", port, process_request=process_request):
        print(f"Relay running on port {port}")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())