"""Record the running stack: an Airflow ingest run, then real ask.py answers, as a narrated video.

    docker compose up -d          (and run the ingest_docs DAG once)
    python media/make_video.py --capture   (asks the real questions, saves media/qa.json)
    python media/make_video.py [airflow url]
Writes media/demo.mp4. Needs: playwright (uses installed Edge), edge-tts, ffmpeg.
"""
import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path

import edge_tts
from playwright.sync_api import sync_playwright

AIRFLOW = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("--") else "http://127.0.0.1:8080"
RUN_WATCH = 20.0  # seconds to watch the DAG run
OUT = Path(__file__).resolve().parent
TMP = OUT / "raw"
SIZE = {"width": 1600, "height": 900}
INTRO, RESULTS, END, FADE, TRIM = 5.0, 7.0, 5.0, 0.5, 1.0
VOICE = "es-ES-AlvaroNeural"


QUESTIONS = ["¿Cuánto cuestan los aparatos para los dientes?", "Si cancelo la cita el mismo día, ¿me cobráis algo?"]


def capture():
    sys.path[:0] = [str(OUT.parent), str(OUT.parent / "dags")]
    import ask
    import rag_lib
    qa = [{"q": q, "hits": [h["source"] for h in rag_lib.search(q)], "answer": ask.ask(q)} for q in QUESTIONS]
    (OUT / "qa.json").write_text(json.dumps(qa, ensure_ascii=False, indent=1), "utf-8")


def record():
    QA = json.loads((OUT / "qa.json").read_text("utf-8"))
    marks = {}
    term = TMP / "terminal.html"
    term.write_text((OUT / "terminal.html").read_text("utf-8").replace("__QA__", json.dumps(QA, ensure_ascii=False)), "utf-8")
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge")
        ctx = browser.new_context(viewport=SIZE, record_video_dir=str(TMP), record_video_size=SIZE, locale="es-ES")
        page = ctx.new_page()
        t0 = time.time()
        mark = lambda k: marks.__setitem__(k, time.time() - t0)
        page.goto(AIRFLOW + "/dags/ingest_docs")
        page.wait_for_load_state("networkidle")
        mark("dag")
        time.sleep(5)
        page.get_by_role("button", name="Trigger").first.click()
        time.sleep(1.2)
        page.locator("[role=dialog]").get_by_role("button", name="Trigger").click()
        mark("run")
        time.sleep(RUN_WATCH)
        page.screenshot(path=str(OUT / "airflow-run.png"))
        page.goto(term.as_uri())
        for i in range(len(QA)):
            mark(f"ask{i}")
            page.evaluate(f"step({i})")
            page.wait_for_function(f"window.done === {i}", timeout=120000)
            time.sleep(4)
            page.screenshot(path=str(OUT / f"answer{i}.png"))
        mark("stop")
        video = page.video
        ctx.close()
        Path(video.path()).replace(TMP / "tour.webm")
        browser.close()
    return marks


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


def compose(rec_len):
    v = "scale=1920:1080:flags=lanczos,fps=30,format=yuv420p,setsar=1"
    a = INTRO - FADE
    b = a + rec_len - FADE
    c = b + RESULTS - FADE
    run("-loop", "1", "-t", str(INTRO), "-i", OUT / "card_intro.png",
        "-ss", str(TRIM), "-i", TMP / "tour.webm",
        "-loop", "1", "-t", str(RESULTS), "-i", OUT / "card_results.png",
        "-loop", "1", "-t", str(END), "-i", OUT / "card_end.png",
        "-filter_complex",
        f"[0]{v}[i];[1]{v},tpad=stop_mode=clone:stop_duration=5,trim=duration={rec_len},setpts=PTS-STARTPTS[r];"
        f"[2]{v}[s];[3]{v}[e];"
        f"[i][r]xfade=transition=fade:duration={FADE}:offset={a}[x1];"
        f"[x1][s]xfade=transition=fade:duration={FADE}:offset={b}[x2];"
        f"[x2][e]xfade=transition=fade:duration={FADE}:offset={c}[out]",
        "-map", "[out]", "-c:v", "libx264", "-crf", "22", "-preset", "slow", TMP / "silent.mp4")
    return a, b, c


async def narrate(lines, video, out):
    inputs, filters = [], []
    for i, (start, end, text) in enumerate(lines):
        clip = TMP / f"v{i}.mp3"
        await edge_tts.Communicate(text, VOICE, rate="+8%").save(str(clip))
        speed = max(1.0, duration(clip) / (end - start))
        if speed > 1.25:
            print(f"line {i} too long ({speed:.2f}x): shorten it")
        inputs += ["-i", str(clip)]
        filters.append(f"[{i + 1}]atempo={min(speed, 2.0):.3f},adelay={int(start * 1000)}:all=1[a{i}]")
    mix = "".join(f"[a{i}]" for i in range(len(lines)))
    filters.append(f"{mix}amix=inputs={len(lines)}:normalize=0,apad[aud]")
    wav = TMP / "voice.wav"
    run("-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono", *inputs, "-filter_complex", ";".join(filters),
        "-map", "[aud]", "-t", str(duration(video)), wav)
    run("-i", video, "-i", wav, "-map", "0:v", "-map", "1:a", "-c:v", "copy", "-c:a", "aac", "-b:a", "128k",
        "-movflags", "+faststart", out)


def main():
    TMP.mkdir(exist_ok=True)
    m = record()
    cards()
    rec_len = m["stop"] - TRIM
    a, b, c = compose(rec_len)
    at = lambda k: a + m[k] - TRIM
    lines = [
        (0.3, a, "Un chatbot que responde con los documentos de la empresa, y dice de dónde sale cada dato."),
        (at("dag") + 0.2, at("run") - 0.2, "Airflow carga los documentos de la clínica cada día."),
        (at("run") + 0.3, at("run") + RUN_WATCH / 2, "Prepara OpenSearch, y luego indexa cada documento en paralelo."),
        (at("run") + RUN_WATCH / 2 + 0.2, at("ask0") - 0.2, "Cada trozo de texto se guarda con su vector, calculado dentro de OpenSearch."),
        (at("ask0") + 0.3, at("ask1") - 0.3, "Un paciente pregunta por los aparatos. El documento dice brackets, y aun así lo encuentra."),
        (at("ask1") + 0.3, b, "Claude solo usa lo que ha encontrado, y cita la fuente de cada dato."),
        (b + 0.4, c, "Con treinta preguntas: la búsqueda híbrida acierta a la primera el ochenta por ciento."),
        (c + 0.4, c + END - 0.3, "El código, el DAG y la evaluación, en GitHub."),
    ]
    asyncio.run(narrate(lines, TMP / "silent.mp4", OUT / "demo.mp4"))
    print("ok", round(duration(OUT / "demo.mp4"), 1), "s", {k: round(v, 1) for k, v in m.items()})


if __name__ == "__main__":
    capture() if "--capture" in sys.argv else main()
