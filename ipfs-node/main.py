import hashlib
import json
import os
from typing import List
import httpx
from fastapi import BackgroundTasks, FastAPI, File, HTTPException, UploadFile
from fastapi.responses import Response
from sqlalchemy import Column, LargeBinary, String, create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:password@db:5432/ipfs_db")
NODE_URL = os.getenv("NODE_URL", "http://ipfs-node-1:8000")
IPFS_PEER = os.getenv("IPFS_PEER", "")
CHUNK_SIZE = 1024 * 64  # 64 КБ

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class Block(Base):
    __tablename__ = "blocks"
    node_url = Column(String, primary_key=True)
    cid = Column(String, primary_key=True)
    data = Column(LargeBinary, nullable=False)

class Manifest(Base):
    __tablename__ = "manifests"
    node_url = Column(String, primary_key=True)
    cid = Column(String, primary_key=True)
    content = Column(String, nullable=False)

class Peer(Base):
    __tablename__ = "peers"
    node_url = Column(String, primary_key=True)

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Mini-IPFS Node", description=f"Узел {NODE_URL}")

def compute_cid(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def split_into_chunks(data: bytes, chunk_size: int = CHUNK_SIZE) -> List[bytes]:
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]

def assemble_chunks(chunks: List[bytes]) -> bytes:
    return b"".join(chunks)

@app.on_event("startup")
def register_node():
    db = SessionLocal()
    try:
        if not db.query(Peer).filter_by(node_url=NODE_URL).first():
            db.add(Peer(node_url=NODE_URL))
            db.commit()
    finally:
        db.close()

def get_active_peers(db) -> List[str]:
    peers = [p.node_url for p in db.query(Peer).all() if p.node_url != NODE_URL]
    if IPFS_PEER and IPFS_PEER not in peers and IPFS_PEER != NODE_URL:
        peers.append(IPFS_PEER)
    return peers

async def replicate_to_peers(manifest_cid: str, peers: List[str]):
    async with httpx.AsyncClient(timeout=5.0) as client:
        for peer in peers:
            try:
                await client.get(f"{peer}/files/{manifest_cid}")
            except Exception:
                pass

@app.put("/files")
async def upload_file(background_tasks: BackgroundTasks, file: UploadFile = File(...)):
    content = await file.read()
    chunks = split_into_chunks(content)
    chunk_cids = []

    db = SessionLocal()
    try:
        for chunk in chunks:
            cid = compute_cid(chunk)
            chunk_cids.append(cid)
            if not db.query(Block).filter_by(node_url=NODE_URL, cid=cid).first():
                db.add(Block(node_url=NODE_URL, cid=cid, data=chunk))

        manifest_dict = {"filename": file.filename, "chunks": chunk_cids}
        manifest_json = json.dumps(manifest_dict, sort_keys=True)
        manifest_cid = compute_cid(manifest_json.encode("utf-8"))

        if not db.query(Manifest).filter_by(node_url=NODE_URL, cid=manifest_cid).first():
            db.add(Manifest(node_url=NODE_URL, cid=manifest_cid, content=manifest_json))

        db.commit()
        peers = get_active_peers(db)
        background_tasks.add_task(replicate_to_peers, manifest_cid, peers)
        return {"cid": manifest_cid, "chunks_count": len(chunk_cids)}
    finally:
        db.close()

@app.get("/blocks/{cid}")
def get_block(cid: str):
    db = SessionLocal()
    try:
        block = db.query(Block).filter_by(node_url=NODE_URL, cid=cid).first()
        if not block:
            raise HTTPException(status_code=404, detail="Block not found")
        return Response(content=block.data, media_type="application/octet-stream")
    finally:
        db.close()

@app.get("/manifests/{cid}")
async def get_manifest(cid: str):
    db = SessionLocal()
    try:
        manifest = db.query(Manifest).filter_by(node_url=NODE_URL, cid=cid).first()
        if manifest:
            return json.loads(manifest.content)

        for peer in get_active_peers(db):
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    resp = await client.get(f"{peer}/manifests/{cid}")
                    if resp.status_code == 200:
                        data = resp.json()
                        db.add(Manifest(node_url=NODE_URL, cid=cid, content=json.dumps(data, sort_keys=True)))
                        db.commit()
                        return data
            except Exception:
                continue

        raise HTTPException(status_code=404, detail="Manifest not found")
    finally:
        db.close()

@app.get("/files/{cid}")
async def download_file(cid: str):
    manifest_data = await get_manifest(cid)
    chunk_cids = manifest_data.get("chunks", [])
    filename = manifest_data.get("filename", "downloaded_file")

    db = SessionLocal()
    chunks = []
    try:
        peers = get_active_peers(db)
        for chunk_cid in chunk_cids:
            block = db.query(Block).filter_by(node_url=NODE_URL, cid=chunk_cid).first()
            if block:
                chunks.append(block.data)
                continue

            found = False
            for peer in peers:
                try:
                    async with httpx.AsyncClient(timeout=3.0) as client:
                        resp = await client.get(f"{peer}/blocks/{chunk_cid}")
                        if resp.status_code == 200:
                            chunk_data = resp.content
                            db.add(Block(node_url=NODE_URL, cid=chunk_cid, data=chunk_data))
                            db.commit()
                            chunks.append(chunk_data)
                            found = True
                            break
                except Exception:
                    continue

            if not found:
                raise HTTPException(status_code=404, detail=f"Chunk {chunk_cid} not found on network")

        file_bytes = assemble_chunks(chunks)
        return Response(
            content=file_bytes,
            media_type="application/octet-stream",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'}
        )
    finally:
        db.close()
