import json, subprocess
tl=json.load(open('/tmp/v2/timeline.json'))
inputs=['-i','/tmp/v2/raw.webm']; filt=[]; labels=[]
for k,x in enumerate(tl):
    inputs+=['-i',f"/tmp/v2/a{x['i']:02d}.wav"]
    ms=int(round(x['start']*1000))
    filt.append(f"[{k+1}:a]adelay={ms}|{ms},aresample=48000[a{k}]"); labels.append(f"[a{k}]")
filt.append(''.join(labels)+f"amix=inputs={len(labels)}:normalize=0:dropout_transition=0,volume=1.0[aout]")
cmd=['ffmpeg','-v','error','-y',*inputs,'-filter_complex',';'.join(filt),'-map','0:v','-map','[aout]',
     '-c:v','libx264','-preset','medium','-crf','23','-pix_fmt','yuv420p','-r','30','-c:a','aac','-b:a','160k','-shortest','-movflags','+faststart',
     '/tmp/v2/Football_Spark_Demo_Short_EN_voice_AR_subs.mp4']
subprocess.run(cmd,check=True)
def ts(t):
    h=int(t//3600); m=int(t%3600//60); s=t%60
    return f"{h:02d}:{m:02d}:{int(s):02d},{int(round((s-int(s))*1000)) % 1000:03d}"
srt=[]
for n,x in enumerate(tl,1):
    srt.append(f"{n}\n{ts(x['start'])} --> {ts(x['start']+x['dur']+0.5)}\n{x['ar']}\n")
open('/tmp/v2/Football_Spark_Demo_Short_AR.srt','w',encoding='utf-8').write('\n'.join(srt))
rows=[]; cur=None
for x in tl:
    if x['step']!=cur:
        cur=x['step']; rows.append(f"\n## {cur}\n\n| Time | English narration (spoken) | Arabic subtitle (on screen) |\n|---|---|---|")
    m=int(x['start']//60); s=x['start']%60
    rows.append(f"| {m}:{s:04.1f} | {x['en']} | {x['ar']} |")
total=tl[-1]['start']+tl[-1]['dur']+1.8
head=f"""# Short demo: narration script and Arabic subtitles

Video: `Football_Spark_Demo_Short_EN_voice_AR_subs.mp4` ({int(total//60)} min {int(total%60)} s, 1600×900, H.264 + AAC audio).
Subtitles: `Football_Spark_Demo_Short_AR.srt` (the same Arabic text that is burned into the video).

**How it was made.** The dashboard was driven by Playwright (headless Chromium) on Linux against the real Streamlit app and the project's real gold data; every click, filter and scroll really happened. The English voice is **synthetic** (Kokoro text-to-speech, voice `am_michael`), generated from the script below and placed at the exact time each Arabic subtitle appears. It was not recorded on Windows, and club badges show initials because crest images are not in the repository.

**To record it with a real voice on Windows:** start the dashboard (`.\\.venv\\Scripts\\python.exe -m streamlit run dashboard/app.py`), visit each page once to warm the cache, start Xbox Game Bar (Win + Alt + R, microphone on with Win + Alt + M) or OBS, and read the English column below in order while doing the same actions. Load the `.srt` file in your video editor (or VLC: Subtitle → Add subtitle file) for the Arabic text. Keep each sentence within the time shown so the subtitles stay in sync.
"""
open('/tmp/v2/Demo_Short_Narration_Script.md','w',encoding='utf-8').write(head+'\n'.join(rows)+'\n')
print('ok', total)
