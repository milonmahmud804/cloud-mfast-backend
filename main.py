import os
import asyncio
import aiohttp
import time
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
import yt_dlp

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DOWNLOAD_DIR = "downloads"
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

@app.get("/")
def home():
    return {"status": "Cloud IDM Backend is Running!"}

async def download_chunk(session, url, start, end, chunk_id, file_path, progress_dict, headers):
    chunk_headers = headers.copy()
    chunk_headers["Range"] = f"bytes={start}-{end}"
    async with session.get(url, headers=chunk_headers) as response:
        with open(file_path, "r+b") as f:
            f.seek(start)
            async for data in response.content.iter_chunked(65536):
                f.write(data)
                progress_dict[chunk_id] += len(data)

async def multi_thread_download(url, filename, websocket: WebSocket, custom_headers: dict, num_threads=16):
    file_path = os.path.join(DOWNLOAD_DIR, filename)
    async with aiohttp.ClientSession() as session:
        async with session.head(url, headers=custom_headers, allow_redirects=True) as resp:
            total_size = int(resp.headers.get("Content-Length", 0))
            accept_ranges = resp.headers.get("Accept-Ranges", "none")

        if total_size == 0 or accept_ranges == "none":
            await websocket.send_json({"status": "downloading", "progress": 0, "info": "Single thread fallback..."})
            async with session.get(url, headers=custom_headers) as resp:
                downloaded = 0
                with open(file_path, "wb") as f:
                    async for chunk in resp.content.iter_chunked(65536):
                        f.write(chunk)
                        downloaded += len(chunk)
                        if total_size > 0:
                            pct = round((downloaded / total_size) * 100, 2)
                            await websocket.send_json({"status": "downloading", "progress": pct})
            return file_path

        with open(file_path, "wb") as f:
            f.seek(total_size - 1)
            f.write(b"\0")

        chunk_size = total_size // num_threads
        progress_dict = {i: 0 for i in range(num_threads)}
        tasks = []

        for i in range(num_threads):
            start = i * chunk_size
            end = total_size - 1 if i == num_threads - 1 else (start + chunk_size - 1)
            tasks.append(download_chunk(session, url, start, end, i, file_path, progress_dict, custom_headers))

        download_future = asyncio.gather(*tasks)
        start_time = time.time()

        while not download_future.done():
            await asyncio.sleep(0.5)
            downloaded = sum(progress_dict.values())
            elapsed = time.time() - start_time
            speed_mbps = round((downloaded / (1024 * 1024)) / max(elapsed, 0.1), 2)
            pct = round((downloaded / total_size) * 100, 2)
            
            thread_progress = [
                round((progress_dict[i] / (chunk_size if i < num_threads - 1 else (total_size - i * chunk_size))) * 100, 1)
                for i in range(num_threads)
            ]

            await websocket.send_json({
                "status": "downloading",
                "progress": pct,
                "speed": f"{speed_mbps} MB/s",
                "threads": thread_progress
            })

        await download_future
    return file_path

@app.websocket("/ws/download")
async def websocket_download(websocket: WebSocket):
    await websocket.accept()
    try:
        data = await websocket.receive_json()
        url = data.get("url")
        is_video = data.get("is_video", False)
        custom_headers = data.get("headers", {"User-Agent": "Mozilla/5.0"})

        if is_video or ".m3u8" in url or "youtube.com" in url or "youtu.be" in url:
            await websocket.send_json({"status": "processing", "info": "Extracting video stream via FFmpeg..."})
            ydl_opts = {
                "outtmpl": f"{DOWNLOAD_DIR}/%(title)s.%(ext)s",
                "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
                "merge_output_format": "mp4",
            }
            loop = asyncio.get_event_loop()
            info = await loop.run_in_executor(None, lambda: yt_dlp.YoutubeDL(ydl_opts).extract_info(url, download=True))
            filename = os.path.basename(yt_dlp.YoutubeDL(ydl_opts).prepare_filename(info))
            if not filename.endswith(".mp4"):
                filename = os.path.splitext(filename)[0] + ".mp4"
        else:
            filename = url.split("/")[-1].split("?")[0] or f"file_{int(time.time())}.bin"
            await multi_thread_download(url, filename, websocket, custom_headers)

        await websocket.send_json({
            "status": "completed",
            "filename": filename,
            "download_url": f"/get-file/{filename}"
        })

    except WebSocketDisconnect:
        print("Client disconnected")
    except Exception as e:
        await websocket.send_json({"status": "error", "message": str(e)})

@app.get("/get-file/{filename}")
async def get_file(filename: str):
    file_path = os.path.join(DOWNLOAD_DIR, filename)
    if os.path.exists(file_path):
        return FileResponse(path=file_path, filename=filename, media_type="application/octet-stream")
    return {"error": "File not found"}
