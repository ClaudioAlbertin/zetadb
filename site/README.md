# zetadb website

One static page, `index.html`: HTML, CSS and a little inline JavaScript, with
the logo SVGs from `assets/logo/` inlined. There is nothing to build, and all
paths are relative, so it works under a GitHub Pages project subpath.

The diagram under "Inside" is four scripts, loaded when it is about to be seen:

- `cluster-stories.js` tells what happens to a request, step by step, at three
  levels of detail: the big picture, inside the sites, and under the hood,
  with the texts. Each step is a function of its own progress, so nothing is
  simulated, and a reader can go back and forth.
- `cluster-sim.js` simulates a whole cluster for the view "Live": Raft, leases,
  scans on followers, transactions across groups, and the storage engine. It
  draws nothing, and also runs in Node (`require`), always the same for a seed.
  `Cluster.missing()` counts which of the latest 400 confirmed writes a majority
  does not have on disk.
- `cluster-parts.js` says what each part of the picture is, for whoever points at
  it, and what is inside, for whoever clicks it.
- `cluster-view.js` draws it all with WebGL 2, without a library.

To look at the page: `python3 -m http.server -d site`. In the console,
`c3.view.at('write', 3, 5, .5)` shows a single moment: story, level, step, and
how much of the step has passed.

## Hosting

`.github/workflows/website.yml` uploads this folder to GitHub Pages whenever
`site/` changes on `main`. One-time setup by a repository admin: Settings →
Pages → Source: **GitHub Actions**. Pages is free for public repositories.

## If the site grows

Pages can serve the output of any build step run in the workflow. If the site
needs a framework, use **SolidJS** (with Vite), and change the workflow to run
the build and upload its output folder. Until then, keep it plain.

The page text states facts from SPEC.md, ARCHITECTURE.md, ROADMAP.md and
BENCHMARKS.md. When those change (status, numbers), update the page. The diagram
follows ARCHITECTURE.md §3 and §4: when a request takes another way there, or a
format changes, change the stories, the parts and the simulation too.
