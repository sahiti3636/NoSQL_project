"""Generate the four pipeline diagrams (TikZ, purple palette matching the Slidesgo template)."""
import subprocess, sys
from pathlib import Path

HERE = Path(__file__).parent

PRE = r"""\documentclass[border=2pt]{standalone}
\usepackage[sfdefault]{FiraSans}
\usepackage[scale=0.9]{FiraMono}
\usepackage{tikz}
\usetikzlibrary{shapes.geometric,arrows.meta,positioning,calc,backgrounds}
\definecolor{pDark}{HTML}{3B2A9E}
\definecolor{pViolet}{HTML}{8B5CF6}
\definecolor{pCyan}{HTML}{4FC3F7}
\definecolor{pPink}{HTML}{E06BDF}
\definecolor{pLight}{HTML}{F2EEFF}
\definecolor{ink}{HTML}{23213A}
\tikzset{
  stage/.style={rounded corners=5pt, draw=pViolet, line width=1.3pt, fill=pLight,
                text width=#1, align=center, inner sep=6pt, text=ink, minimum height=2.55cm},
  stage/.default=4.3cm,
  store/.style={cylinder, shape border rotate=90, aspect=0.18, draw=pViolet, line width=1.3pt,
                fill=pLight, text width=3.6cm, align=center, inner sep=4pt, text=ink,
                minimum height=2.9cm},
  query/.style={rounded corners=6pt, left color=pViolet, right color=pCyan, draw=none,
                text width=6.0cm, align=center, inner sep=7pt, text=white, minimum height=1.85cm},
  io/.style={rounded corners=5pt, draw=pDark, dashed, line width=1pt, fill=white,
             text width=2.5cm, align=center, inner sep=6pt, text=ink, minimum height=2.55cm},
  flow/.style={-{Stealth[length=8pt,width=7pt]}, line width=1.6pt, draw=pViolet},
  title/.style={font=\bfseries\large, text=pDark},
}
\newcommand{\T}[1]{{\bfseries\color{pDark}\large #1}\\[3pt]}
\newcommand{\Q}[2]{{\bfseries\Large #1}\quad{\bfseries\normalsize #2}\\[2pt]}
\newcommand{\cd}[1]{{\ttfamily #1}}
\begin{document}
\hyphenpenalty=10000 \exhyphenpenalty=10000
\begin{tikzpicture}[font=\normalsize]
"""

BODY = r"""
%% ---- row 1: input -> ingest -> parse -> keep
\node[io] (in) at (1.55,9.3) {{\bfseries\color{pDark}\large Batch $N$}\\[3pt]1--2 unchanged byte pieces};
\node[stage=4.5cm, right=0.7cm of in] (ing) {\T{%(ingT)s}%(ingB)s};
\node[stage=6.0cm, right=0.75cm of ing] (par) {\T{%(parT)s}%(parB)s};
\node[store, right=0.7cm of par] (keep) {\T{%(keepT)s}%(keepB)s};
\draw[flow] (in) -- (ing);
\draw[flow] (ing) -- (par);
\draw[flow] (par) -- (keep);
%% ---- row 2: queries
\node[query] (q1) at (4.0,4.25) {\Q{Q1}{%(q1T)s}%(q1B)s};
\node[query] (q2) at (11.45,4.25) {\Q{Q2}{%(q2T)s}%(q2B)s};
\node[query] (q3) at (18.9,4.25) {\Q{Q3}{%(q3T)s}%(q3B)s};
\coordinate (bus) at (keep.south |- 0,6.35);
\draw[line width=1.6pt, pViolet] (keep.south) -- (bus);
\draw[flow] (bus) -| (q1.north);
\draw[flow] (bus) -| (q2.north);
\draw[flow] (bus) -| (q3.north);
\node[fill=white, inner sep=3pt, text=pDark, font=\small\itshape] at ($(q1.north |- bus)!0.5!(q2.north |- bus)$) {%(busNote)s};
%% ---- row 3: outputs
\node[rounded corners=6pt, draw=pDark, line width=1.2pt, fill=pLight, text width=21.9cm, align=center,
      inner sep=7pt, text=ink] (out) at (11.45,0.95)
  {{\bfseries\color{pDark}Outputs}\quad \cd{q1.tsv}\,·\,\cd{q2.tsv}\,·\,\cd{q3.tsv}\,·\,\cd{malformed.tsv}
   \quad$\longrightarrow$\quad loader: \cd{COPY}, one transaction per batch \quad$\longrightarrow$\quad {\bfseries PostgreSQL}\\[3pt]
   {\color{pDark}\bfseries finalize():} %(fin)s};
\draw[flow] (q1.south) -- (q1.south |- out.north);
\draw[flow] (q2.south) -- (q2.south |- out.north);
\draw[flow] (q3.south) -- (q3.south |- out.north);
"""

END = r"""\end{tikzpicture}
\end{document}
"""

E = {
 "mongodb": dict(
   ingT="Ingest", ingB=r"Python only moves bytes:\\decode UTF-8, strip one \cd{\textbackslash r}\\\cd{insert\_many\{b, n, raw\}}\\$\rightarrow$ \cd{raw\_<run>}",
   parT="Parse: one aggregation", parB=r"\cd{\$regexFind} envelope + month lookup\\request regex, fallback only if needed\\typed fields $\rightarrow$ \cd{\$merge}\\raw documents then deleted",
   keepT=r"\cd{parsed\_<run>}", keepB=r"valid rows +\\malformed raw text\\index \cd{(b, ok)}",
   q1T=r"\cd{\$group} (date, status)", q1B=r"request count, \cd{\$sum} bytes",
   q2T=r"top 20 paths first", q2B=r"\cd{\$group} path $\rightarrow$ \cd{\$sort} $\rightarrow$ \cd{\$limit 20}\\\cd{\$match} the 20 $\rightarrow$ distinct hosts",
   q3T=r"two-stage \cd{\$group}", q3B=r"(date, hour, host) $\rightarrow$ (date, hour)\\errors, total, rate, error hosts",
   busNote=r"this batch: \cd{\{b: N, ok: true\}}",
   outNote=r"(rows written from the cursor)",
   fin=r"the same three queries over \cd{\{ok: true\}}, i.e. every batch; counts by \cd{\$group} on \cd{ok}"),
 "hive": dict(
   ingT="Ingest: external table", ingB=r"\cd{RegexSerDe '([\textbackslash s\textbackslash S]*)'}\\one column = the whole line\\(0x01 cannot split it)",
   parT="Parse: ONE multi-insert scan", parB=r"\cd{regexp\_extract} with contract regex\\month via \cd{str\_to\_map}\\$\rightarrow$ parsed, malformed and counts\\from a single read of the batch",
   keepT="ORC tables", keepB=r"\cd{parsed\_records}\\\cd{malformed\_records}\\partitioned by \cd{batch\_id}",
   q1T=r"\cd{GROUP BY}", q1B=r"\cd{log\_date, status\_code}\\\cd{count(*)}, \cd{sum(bytes)}",
   q2T=r"CTE top 20", q2B=r"\cd{ORDER BY} count, path \cd{LIMIT 20}\\\cd{JOIN} back $\rightarrow$ \cd{count(DISTINCT host)}",
   q3T=r"conditional aggregates", q3B=r"\cd{sum(if(error,1,0))}\\\cd{count(DISTINCT if(error, host, NULL))}",
   busNote=r"this batch: \cd{WHERE batch\_id = N}",
   outNote=r"(\cd{INSERT OVERWRITE LOCAL DIRECTORY \ldots ESCAPED BY})",
   fin=r"the same queries with no batch filter (all partitions); one Hive database \cd{etl\_<run>} per run, scripts run by beeline"),
 "mapreduce": dict(
   ingT="ParseJob (map only)", ingB=r"\cd{TextInputFormat}, lines end at \cd{\textbackslash n}\\\cd{Matcher.find()} with contract regex\\month map from \cd{/contracts}",
   parT=r"MultipleOutputs", parB=r"valid $\rightarrow$ \cd{LogRecord} SequenceFile\\(binary: 0x01 and tabs stay safe)\\malformed $\rightarrow$ escaped text\\job counters $\rightarrow$ counts",
   keepT=r"\cd{mr\_data/}", keepB=r"\cd{parsed/batch\_*}\\\cd{malformed/batch\_*}",
   q1T=r"Q1Job", q1B=r"map (date, status) $\rightarrow$ (1, bytes)\\combiner sums, one reducer",
   q2T=r"Q2Job: two jobs", q2B=r"job 1: (count, bytes) per path, top-20 heap\\job 2: distinct hosts of the 20 only",
   q3T=r"Q3Job", q3B=r"map (date, hour) $\rightarrow$ partial\\counts + error-host set, merged",
   busNote=r"this batch's folder",
   outNote=r"(\cd{CopyText} rows)",
   fin=r"Q1--Q3 over the glob \cd{parsed/batch\_*} + \cd{CountJob};\enspace \cd{RunJobs}: all jobs of a batch in one JVM, 100 ms polling"),
 "pig": dict(
   ingT="Ingest: TextLoader", ingB=r"\cd{-D} record delimiter = \cd{\textbackslash n}\\strip one trailing \cd{\textbackslash r}\\batch folder loaded as is",
   parT="Parse in Pig Latin", parB=r"\cd{REGEX\_EXTRACT\_ALL('false')}\\(find, like Hive and Java)\\\cd{JOIN months.tsv} (replicated)\\\cd{SPLIT} into good / bad",
   keepT=r"BinStorage", keepB=r"\cd{parsed/batch\_*}\\\cd{malformed/batch\_*}\\(types kept)",
   q1T=r"\cd{GROUP} (date, status)", q1B=r"\cd{COUNT\_STAR}, \cd{SUM(bytes)}",
   q2T=r"top 20 in one reducer", q2B=r"nested \cd{ORDER} by count, \cd{Utf8Key} UDF\\replicated \cd{JOIN} $\rightarrow$ \cd{DISTINCT} hosts",
   q3T=r"\cd{GROUP} (date, hour)", q3B=r"nested \cd{FILTER} errors\\+ \cd{DISTINCT} error hosts",
   busNote=r"this batch's folder",
   outNote=r"(\cd{REPLACE}-escaped)",
   fin=r"the same scripts over \cd{parsed/batch\_*};\enspace one Pig session per batch runs parse + Q1 + Q2 + Q3"),
}

for name, d in E.items():
    tex = HERE / f"{name}.tex"
    tex.write_text(PRE + (BODY % d) + END, encoding="utf-8")
    r = subprocess.run(["/opt/homebrew/bin/tectonic", str(tex)], cwd=HERE, capture_output=True, text=True)
    errs = [l for l in (r.stdout + r.stderr).splitlines() if l.startswith("error") or "Overfull" in l]
    print(name, "ok" if r.returncode == 0 else "FAILED", errs[:4])
    if r.returncode == 0:
        subprocess.run(["pdftoppm", "-r", "300", "-png", "-singlefile", str(HERE / f"{name}.pdf"), str(HERE / f"{name}")], check=True)
