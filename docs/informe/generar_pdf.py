"""Genera el PDF del informe en dos pasadas: la primera ubica cada título en su página y la
segunda escribe el índice con esos números."""
import html as H
import re
import subprocess
import sys
from pathlib import Path

fuente = Path(sys.argv[1]).resolve()        # docs/informe/informe.html
salida = Path(sys.argv[2]).resolve()        # PDF final
trabajo = Path(sys.argv[3]).resolve()       # carpeta temporal
trabajo.mkdir(parents=True, exist_ok=True)
CHROME = Path.home() / "Library/Caches/ms-playwright/chromium_headless_shell-1194/chrome-mac/headless_shell"

texto = fuente.read_text(encoding="utf-8")

# Títulos que van al índice
titulos = []
for m in re.finditer(r'<h([12]) data-toc="([12])"([^>]*)>(.*?)</h\1>', texto, re.S):
    interior = m.group(4)
    num = re.search(r'<span class="num">([^<]+)</span>', interior)
    limpio = H.unescape(re.sub(r"<[^>]+>", "", re.sub(r'<span class="num">[^<]+</span>', "", interior))).strip()
    titulos.append({"nivel": int(m.group(2)), "num": num.group(1) if num else "", "titulo": limpio})


def armar(paginas):
    items = []
    for i, t in enumerate(titulos):
        etiqueta = (t["num"] + "  " if t["num"] else "") + t["titulo"]
        pg = paginas[i] if paginas else "00"
        items.append(f'<li class="n{t["nivel"]}"><span class="tt">{H.escape(etiqueta)}</span>'
                     f'<span class="puntos"></span><span class="pg">{pg}</span></li>')
    doc = texto.replace('<ul class="toc" id="toc"></ul>', '<ul class="toc" id="toc">' + "".join(items) + "</ul>")
    doc = doc.replace("<head>", f'<head><base href="{fuente.parent.as_uri()}/">', 1)
    return doc


def render(doc, pdf):
    tmp = trabajo / "informe_tmp.html"
    tmp.write_text(doc, encoding="utf-8")
    subprocess.run([str(CHROME), "--headless", "--disable-gpu", "--no-pdf-header-footer",
                    "--allow-file-access-from-files", "--run-all-compositor-stages-before-draw",
                    "--virtual-time-budget=15000", f"--print-to-pdf={pdf}", tmp.as_uri()],
                   check=True, capture_output=True)


def norm(s):
    return re.sub(r"\s+", " ", s).strip()


def ubicar(pdf):
    n = int(re.search(r"Pages:\s+(\d+)", subprocess.run(["pdfinfo", str(pdf)], capture_output=True, text=True).stdout).group(1))
    paginas_txt = []
    for p in range(1, n + 1):
        t = subprocess.run(["pdftotext", "-f", str(p), "-l", str(p), "-layout", str(pdf), "-"],
                           capture_output=True, text=True).stdout
        paginas_txt.append([norm(l) for l in t.splitlines() if l.strip()])
    resultado, desde = [], 3          # el índice está en la página 2
    for t in titulos:
        buscados = {norm(f'{t["num"]} {t["titulo"]}'), norm(t["titulo"])}
        encontrada = None
        for p in range(desde, n + 1):
            if any(l in buscados for l in paginas_txt[p - 1]):
                encontrada = p
                break
        if encontrada is None:
            raise SystemExit(f"No encontré el título: {t}")
        resultado.append(encontrada)
        desde = encontrada
    return resultado, n


borrador = trabajo / "borrador.pdf"
render(armar(None), borrador)
paginas, n = ubicar(borrador)
render(armar(paginas), salida)
final, n2 = ubicar(salida)
print("páginas:", n2, "· índice estable:", final == paginas)
for t, p in zip(titulos, final):
    print(f'{p:>3}  {"   " if t["nivel"] == 2 else ""}{t["num"]} {t["titulo"]}')
