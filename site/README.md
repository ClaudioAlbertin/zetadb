# zetadb website

One static page, `index.html`: HTML, CSS and a little inline JavaScript, with
the logo SVGs from `assets/logo/` inlined. There is nothing to build. Assets
are referenced by relative path, so it works under a GitHub Pages project
subpath. `fonts/` holds the self-hosted Inter, Space Grotesk (needed by the
logo wordmark) and JetBrains Mono; `og.png` is the social preview, and its
absolute URL in `index.html` assumes the Pages address
`https://claudioalbertin.github.io/zetadb/`. Preview locally with
`python3 -m http.server` inside `site/`, since opening the file directly
breaks the relative font paths.

## Hosting

`.github/workflows/pages.yml` uploads this folder to GitHub Pages whenever
`site/` changes on `main`. One-time setup by a repository admin: Settings →
Pages → Source: **GitHub Actions**. Pages is free for public repositories.

## If the site grows

Pages can serve the output of any build step run in the workflow. If the site
needs a framework, use **SolidJS** (with Vite), and change the workflow to run
the build and upload its output folder. Until then, keep it plain.

The page text states facts from SPEC.md, ARCHITECTURE.md, ROADMAP.md and
BENCHMARKS.md. When those change (status, numbers), update the page.
