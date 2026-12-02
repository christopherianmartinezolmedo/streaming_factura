"""Genera main.tex (cuerpo del reporte) a partir de invoices.ipynb ya ejecutado."""
import json, re

nb = json.load(open("invoices.ipynb"))

def limpia(t):
    t = t.replace("\r", "\n")
    lineas = []
    for l in t.split("\n"):
        l = re.sub(r"\[Stage \d+:[^\]]*\]", "", l).rstrip()
        if l.strip() == "" and (not lineas or lineas[-1] == ""):
            continue
        lineas.append(l)
    return "\n".join(lineas).strip()

def esc(s):
    for a, b in [("\\", r"\textbackslash{}"), ("_", r"\_"), ("&", r"\&"), ("%", r"\%"), ("#", r"\#"), ("$", r"\$")]:
        s = s.replace(a, b)
    return s

def _inline(s):
    r = ""
    for p in re.split(r"(`[^`]+`)", s):
        if p.startswith("`"):
            r += r"\texttt{" + esc(p[1:-1]) + "}"
        else:
            p = esc(p)
            p = re.sub(r"\*\*([^*]+)\*\*", r"\\textbf{\1}", p)
            p = re.sub(r"\*([^*]+)\*", r"\\emph{\1}", p)
            r += p
    return r

def md_inline(s):
    out = []
    for l in s.split("\n"):
        if l.startswith("### "):
            out.append(r"\subsection{" + _inline(l[4:]).replace(r"\texttt{", "").replace("}", "", 0) + "}")
        else:
            out.append(_inline(l))
    return "\n".join(out)

PRE = open("preambulo.tex", encoding="utf8").read()
out = [PRE, r"\begin{document}", open("portada.tex", encoding="utf8").read(),
       r"\tableofcontents", r"\newpage", open("intro.tex", encoding="utf8").read()]

for c in nb["cells"][1:]:
    src = "".join(c["source"])
    if c["cell_type"] == "markdown":
        if src.startswith("## "):
            titulo = src[3:].split("\n")[0]
            resto = "\n".join(src.split("\n")[1:]).strip()
            titulo = re.sub(r"`([^`]+)`", r"\1", titulo)
            out.append(r"\section{" + esc(re.sub(r"`", "", titulo)) + "}")
            if resto:
                out.append(md_inline(resto))
        else:
            out.append(md_inline(src))
        continue
    out.append(r"\textbf{Código:}" + "\n" + r"\begin{Verbatim}[fontsize=\footnotesize,breaklines=true,frame=single]" + "\n" + src + "\n" + r"\end{Verbatim}")
    salida = ""
    for o in c.get("outputs", []):
        if o["output_type"] == "stream" and o["name"] == "stdout":
            salida += "".join(o["text"])
    salida = limpia(salida)
    if salida:
        out.append(r"\textbf{Salida:}" + "\n" + r"\begin{Verbatim}[fontsize=\footnotesize,breaklines=true,frame=single]" + "\n" + salida + "\n" + r"\end{Verbatim}")

out.append(open("cierre.tex", encoding="utf8").read())
out.append(r"\end{document}")
open("main.tex", "w", encoding="utf8").write("\n\n".join(out))
print("main.tex listo")
