# zetadb website

One static page, `index.html`: HTML, CSS and a little inline JavaScript, with
the logo SVGs from `assets/logo/` inlined. There is nothing to build, and it
has no relative asset paths, so it works under a GitHub Pages project subpath.

## Hosting

`.github/workflows/website.yml` uploads this folder to GitHub Pages whenever
`site/` changes on `main`. One-time setup by a repository admin: Settings →
Pages → Source: **GitHub Actions**. Pages is free for public repositories.

## If the site grows

Pages can serve the output of any build step run in the workflow. If the site
needs a framework, use **SolidJS** (with Vite), and change the workflow to run
the build and upload its output folder. Until then, keep it plain.

The page text states facts from SPEC.md, ARCHITECTURE.md, ROADMAP.md and
BENCHMARKS.md. When those change (status, numbers), update the page.
