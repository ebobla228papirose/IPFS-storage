import io
import os
import random
from datetime import datetime
import httpx
from fastapi import FastAPI, HTTPException
from PIL import Image, ImageDraw

TARGET_NODE = os.getenv("TARGET_NODE", "http://ipfs-node-1:8000")

app = FastAPI(title="IPFS Uploader Service", description="Генератор файлов и загрузчик в Mini-IPFS")

def generate_random_image() -> bytes:
    """Генерирует PNG-картинку размером 800x600 со случайным фоном и текстом."""
    width, height = 800, 600
    bg_color = (random.randint(30, 220), random.randint(30, 220), random.randint(30, 220))
    img = Image.new("RGB", (width, height), color=bg_color)
    draw = ImageDraw.Draw(img)

    # Рисуем случайные круги, чтобы файл весил побольше и резался на несколько чанков
    for _ in range(50):
        x1, y1 = random.randint(0, width), random.randint(0, height)
        x2, y2 = x1 + random.randint(20, 150), y1 + random.randint(20, 150)
        color = (random.randint(0, 255), random.randint(0, 255), random.randint(0, 255))
        draw.ellipse([x1, y1, x2, y2], fill=color)

    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
    draw.text((20, 20), f"Generated at: {timestamp}", fill=(255, 255, 255))

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()

@app.post("/generate-and-upload")
async def generate_and_upload():
    """Генерирует картинку и загружает её на IPFS-ноду."""
    image_bytes = generate_random_image()
    filename = f"generated_{random.randint(1000, 9999)}.png"

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            files = {"file": (filename, image_bytes, "image/png")}
            resp = await client.put(f"{TARGET_NODE}/files", files=files)
            resp.raise_for_status()
            ipfs_data = resp.json()
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Ошибка связи с IPFS-нодой: {str(e)}")

    return {
        "message": "Файл успешно сгенерирован и загружен в IPFS",
        "filename": filename,
        "size_bytes": len(image_bytes),
        "target_node": TARGET_NODE,
        "ipfs_response": ipfs_data
    }
