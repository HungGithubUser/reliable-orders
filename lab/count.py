import sys, json, pathlib, tiktoken
e = tiktoken.get_encoding("o200k_base"); o = pathlib.Path(sys.argv[1]); r = {}
for f in sorted(o.glob("*/*.txt")):
    t = f.read_text(encoding="utf-8", errors="replace")
    r.setdefault(f.parent.name, {})[f.stem] = {"chars": len(t), "bytes": f.stat().st_size, "tok4": round(f.stat().st_size / 4), "o200k": len(e.encode(t, disallowed_special=()))}
(o / "counts.json").write_text(json.dumps(r, indent=1))
