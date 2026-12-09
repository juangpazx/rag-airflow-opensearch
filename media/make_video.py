"""Record a live Airflow run and a real question, add title cards and a Spanish voice-over.

    docker compose up -d        # Airflow on :8080, OpenSearch on :9200, docs already ingested once
    python media/make_video.py
Writes media/demo.mp4 and media/card_*.png. Needs: playwright (uses installed Edge), edge-tts, ffmpeg.
"""
import asyncio
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import edge_tts
from playwright.sync_api import sync_playwright

OUT = Path(__file__).resolve().parent
ROOT = OUT.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "dags"))
import ask  # noqa: E402
import rag_lib  # noqa: E402

AIRFLOW = "http://localhost:8080"
TMP = OUT / "raw"
SIZE = {"width": 1600, "height": 900}
INTRO, RESULTS, END, FADE = 5.0, 8.0, 5.0, 0.5
VOICE = "es-ES-AlvaroNeural"
QUESTION = "Se me ha roto un diente un sábado por la tarde, ¿qué hago?"


def api(path, body=None):
    req = urllib.request.Request(AIRFLOW + "/api/v2" + path, method="POST" if body else "GET",
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return json.load(r)


def record(demo):
    """Returns (segments, marks): kept [start, end] ranges and named moments, in recording seconds."""
    segments, marks = [], {}
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge")
        ctx = browser.new_context(viewport=SIZE, record_video_dir=str(TMP), record_video_size=SIZE, locale="es-ES")
        page = ctx.new_page()
        t0 = time.time()
        now = lambda: time.time() - t0  # noqa: E731

        # Scene 1: a live run of the ingest DAG.
        page.goto(AIRFLOW + "/dags/ingest_docs")
        page.wait_for_timeout(2000)
        run_id = api("/dags/ingest_docs/dagRuns", {"logical_date": None})["dag_run_id"]
        page.goto(f"{AIRFLOW}/dags/ingest_docs/runs/{urllib.parse.quote(run_id, safe='')}")
        page.wait_for_timeout(1500)
        if page.get_by_role("button", name="Show Graph").count():
            page.get_by_role("button", name="Show Graph").click()
            page.wait_for_timeout(800)
        handle = page.locator("[data-panel-resize-handle-id]").first.bounding_box()
        if handle:  # widen the graph panel
            y = handle["y"] + handle["height"] / 2
            page.mouse.move(handle["x"] + 1, y)
            page.mouse.down()
            page.mouse.move(1050, y, steps=15)
            page.mouse.up()
            page.wait_for_timeout(400)
        page.get_by_role("button", name="fit view").click()
        page.wait_for_timeout(400)
        start = now()
        marks["airflow"] = start
        # Keep three moments of the run, not the whole wait: the start, the mapped tasks running in parallel, the end.
        quoted = urllib.parse.quote(run_id, safe="")
        mapped = None
        while api(f"/dags/ingest_docs/dagRuns/{quoted}")["state"] not in ("success", "failed"):
            if mapped is None:
                tis = api(f"/dags/ingest_docs/dagRuns/{quoted}/taskInstances")["task_instances"]
                if sum(t["task_id"] == "index_file" and t["state"] == "running" for t in tis) >= 4:
                    mapped = now()
            time.sleep(0.5)
        done = now()
        time.sleep(3)
        mapped = mapped or start + 5
        segments += [(start, min(start + 4, mapped)), (mapped, min(mapped + 7, done)), (done - 0.5, now())]

        # Scene 2: a real question, answered from the indexed documents.
        page.goto((OUT / "ask.html").as_uri())
        page.wait_for_load_state("load")
        page.wait_for_timeout(500)
        start = now()
        m = page.evaluate("play", demo)
        marks.update({k: start + v / 1000 for k, v in m.items()})
        time.sleep(8)
        segments.append((start, now()))

        video = page.video
        ctx.close()
        Path(video.path()).replace(TMP / "tour.webm")
        browser.close()
    return segments, marks


def cards():
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge")
        page = browser.new_page(viewport=SIZE)
        for name in ("intro", "results", "end"):
            page.goto((OUT / "cards.html").as_uri() + "#" + name)
            page.reload()
            page.screenshot(path=str(OUT / f"card_{name}.png"))
        browser.close()


def run(*args):
    subprocess.run(["ffmpeg", "-v", "error", "-y", *args], check=True)


def duration(path):
    out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(path)],
                         capture_output=True, text=True, check=True)
    return float(out.stdout)


def compose(segments):
    """intro card -> kept recording ranges -> results card -> end card, 0.5 s crossfades, 1080p."""
    v = "scale=1920:1080:flags=lanczos,fps=30,format=yuv420p,setsar=1"
    rec_len = sum(e - s for s, e in segments)
    cuts = "".join(f"[1:v]trim=start={s:.3f}:end={e:.3f},setpts=PTS-STARTPTS[c{i}];" for i, (s, e) in enumerate(segments))
    joined = "".join(f"[c{i}]" for i in range(len(segments)))
    a = INTRO - FADE
    b = a + rec_len - FADE
    c = b + RESULTS - FADE
    run("-loop", "1", "-t", str(INTRO), "-i", OUT / "card_intro.png",
        "-i", TMP / "tour.webm",
        "-loop", "1", "-t", str(RESULTS), "-i", OUT / "card_results.png",
        "-loop", "1", "-t", str(END), "-i", OUT / "card_end.png",
        "-filter_complex",
        f"{cuts}{joined}concat=n={len(segments)}:v=1:a=0,{v}[r];[0]{v}[i];[2]{v}[s];[3]{v}[e];"
        f"[i][r]xfade=transition=fade:duration={FADE}:offset={a}[x1];"
        f"[x1][s]xfade=transition=fade:duration={FADE}:offset={b}[x2];"
        f"[x2][e]xfade=transition=fade:duration={FADE}:offset={c}[out]",
        "-map", "[out]", "-c:v", "libx264", "-crf", "22", "-preset", "slow", TMP / "silent.mp4")

    def at(t):
        """Recording time -> time in the final video."""
        pos = a
        for s, e in segments:
            if t <= e:
                return pos + max(0.0, t - s)
            pos += e - s
        return pos

    return a, b, c, at


async def narrate(lines, video, out):
    inputs, filters = [], []
    for i, (start, end, text) in enumerate(lines):
        clip = TMP / f"v{i}.mp3"
        await edge_tts.Communicate(text, VOICE, rate="+8%").save(str(clip))
        speed = max(1.0, duration(clip) / (end - start))
        if speed > 1.25:
            print(f"line {i} too long ({speed:.2f}x): shorten it")
        inputs += ["-i", str(clip)]
        filters.append(f"[{i + 1}]atempo={speed:.3f},adelay={int(start * 1000)}:all=1[a{i}]")
    mix = "".join(f"[a{i}]" for i in range(len(lines)))
    filters.append(f"{mix}amix=inputs={len(lines)}:normalize=0,apad[aud]")
    wav = TMP / "voice.wav"
    run("-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono", *inputs, "-filter_complex", ";".join(filters),
        "-map", "[aud]", "-t", str(duration(video)), wav)
    run("-i", video, "-i", wav, "-map", "0:v", "-map", "1:a", "-c:v", "copy", "-c:a", "aac", "-b:a", "128k",
        "-movflags", "+faststart", out)


def main():
    TMP.mkdir(exist_ok=True)
    demo = {
        "question": QUESTION,
        "sources": [h["source"] for h in rag_lib.search(QUESTION)],
        "answer": ask.ask(QUESTION),
    }
    (TMP / "ask_demo.json").write_text(json.dumps(demo, ensure_ascii=False, indent=1), encoding="utf-8")
    segments, m = record(demo)
    cards()
    a, b, c, at = compose(segments)
    mid = (at(m["airflow"]) + at(m["search"])) / 2
    lines = [
        (0.3, a, "Este sistema responde con los documentos de una clínica."),
        (at(m["airflow"]) + 0.2, mid - 0.2, "Cada día, Airflow ingesta los documentos."),
        (mid, at(m["search"]) - 0.2, "Indexa cada fichero en paralelo, y OpenSearch calcula los embeddings."),
        (at(m["search"]) + 0.1, at(m["answer"]) - 0.1, "Busca por palabras y por significado."),
        (at(m["answer"]) + 0.1, b, "Claude responde solo con esos documentos, y cita la fuente de cada dato."),
        (b + 0.4, c, "Con treinta preguntas, la búsqueda híbrida acierta a la primera el ochenta por ciento."),
        (c + 0.4, c + END - 0.3, "El código, el DAG y la evaluación, en GitHub."),
    ]
    asyncio.run(narrate(lines, TMP / "silent.mp4", OUT / "demo.mp4"))
    print("ok", round(duration(OUT / "demo.mp4"), 1), "s")


if __name__ == "__main__":
    main()
