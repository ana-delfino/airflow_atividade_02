"""Gera relatorio/relatorio_atividade_02.pdf a partir do README.md (evidências incluídas).

Fluxo: pandoc (Markdown -> HTML com CSS) -> Chrome headless via Playwright (HTML -> PDF).
Os diagramas Mermaid são renderizados no navegador antes da impressão.

Pré-requisitos: pandoc instalado, Google Chrome instalado e ``pip install playwright``.
Uso (na raiz do projeto):  python scripts/gerar_pdf.py
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

from playwright.sync_api import sync_playwright

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "relatorio" / "relatorio_atividade_02.pdf"
HTML = RAIZ / "relatorio" / "relatorio.html"

CSS = """
body { font-family: -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif; font-size: 10.5pt;
       line-height: 1.45; color: #1f2328; max-width: 980px; margin: 0 auto; }
h1 { color: #0b6e6e; border-bottom: 2px solid #0b6e6e; padding-bottom: 4px; }
h2 { color: #0b6e6e; border-bottom: 1px solid #d0d7de; padding-bottom: 3px; margin-top: 28px;
     break-after: avoid; }
h3 { color: #12505a; break-after: avoid; }
code { background: #f3f4f6; padding: 1px 4px; border-radius: 4px; font-size: 9pt; }
pre { background: #f6f8fa; border: 1px solid #d0d7de; border-radius: 6px; padding: 8px 10px;
      font-size: 7.8pt; line-height: 1.3; white-space: pre-wrap; overflow-wrap: anywhere; }
pre code { background: none; padding: 0; }
table { border-collapse: collapse; margin: 8px 0; font-size: 9pt; }
th, td { border: 1px solid #d0d7de; padding: 4px 8px; text-align: left; vertical-align: top; }
th { background: #e8f3f3; }
img { max-width: 100%; border: 1px solid #d0d7de; border-radius: 4px; break-inside: avoid; }
blockquote { border-left: 4px solid #0b6e6e; margin: 8px 0; padding: 2px 12px; background: #f2f8f8; }
pre.mermaid { background: white; border: none; text-align: center; }
"""


def main() -> None:
    """Converte o README em PDF."""
    SAIDA.parent.mkdir(exist_ok=True)
    markdown = (RAIZ / "README.md").read_text(encoding="utf-8")
    # Blocos ```mermaid viram <pre class="mermaid"> para o mermaid.js desenhar
    markdown = re.sub(
        r"```mermaid\n(.*?)```",
        lambda m: f'<pre class="mermaid">\n{m.group(1)}</pre>',
        markdown,
        flags=re.DOTALL,
    )
    html = subprocess.run(
        ["pandoc", "-f", "gfm", "-t", "html5", "--standalone", "--metadata", "title=Atividade 02"],
        input=markdown,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    html = html.replace(
        "</head>",
        # caminhos relativos do README (evidencias/img/...) resolvidos a partir da raiz do projeto
        f'<base href="{RAIZ.as_uri()}/"><style>{CSS}</style>'
        '<script src="https://cdn.jsdelivr.net/npm/mermaid@10.9.1/dist/mermaid.min.js"></script>'
        "<script>mermaid.initialize({startOnLoad:true, theme:'neutral'});</script></head>",
    )
    # o título vira só metadado (o README já tem um h1)
    html = re.sub(r'<header id="title-block-header">.*?</header>', "", html, flags=re.DOTALL)
    HTML.write_text(html, encoding="utf-8")

    with sync_playwright() as p:
        navegador = p.chromium.launch(channel="chrome", headless=True)
        pagina = navegador.new_page()
        pagina.goto(HTML.as_uri())
        pagina.wait_for_load_state("networkidle")
        pagina.wait_for_function("document.querySelectorAll('pre.mermaid:not([data-processed])').length === 0")
        pagina.pdf(
            path=str(SAIDA),
            format="A4",
            margin={"top": "14mm", "bottom": "14mm", "left": "12mm", "right": "12mm"},
            print_background=True,
            display_header_footer=True,
            header_template="<span></span>",
            footer_template=(
                '<div style="font-size:8px;width:100%;text-align:center;color:#777">'
                "Calango Investimentos · Atividade 02 · Airflow Distribuído · "
                '<span class="pageNumber"></span>/<span class="totalPages"></span></div>'
            ),
        )
        navegador.close()
    HTML.unlink()
    print(f"PDF gerado: {SAIDA.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
