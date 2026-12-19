# zetadb logo

A raster Z with a ζ tail. Each file comes in two versions: `-dark` for use on
dark backgrounds and `-light` for use on light backgrounds.

| File | Use |
| --- | --- |
| `zetadb-mark-*.svg` | The mark on its own: favicon, avatar, small spaces |
| `zetadb-lockup-*.svg` | Horizontal lockup: site header, documentation |
| `zetadb-stacked-*.svg` | Stacked lockup: hero sections, square spaces |
| `zetadb-lockup-animated-*.svg` | Horizontal lockup with the commit animation, for the website |

## Colours

| Role | On dark | On light |
| --- | --- | --- |
| Z and "zeta" | `#F3F1EC` | `#0D0F14` |
| "db" | `#9AA0AE` | `#5B6070` |
| Tail | Same as Z, at opacity 0.55 | Same as Z, at opacity 0.55 |
| Commit accent (animation only) | `#4C6FFF` | `#4C6FFF` |
| Background | `#0D0F14` | `#F3F1EC` |

## Type

The wordmark is set in Space Grotesk at weight 600 with letter spacing
−0.045em. The text in the SVGs is live text, not outlines, so the page has to
load the font. Inline the SVG in the page's HTML, or the text falls back to
another font:

```html
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@600&display=swap" rel="stylesheet">
```

The mark files contain no text and work anywhere, including as an `<img>`.

## Animation

`zetadb-lockup-animated-*.svg` plays once, as soon as it renders. The top bar
starts committed. Below it, each line of the Z lights up in the accent colour,
is sometimes rejected and retried, and then turns solid. The tail stays in the
darker tone. The animation takes about 1.1 s and ends on the static logo.

- Inline the SVG in the page so that it plays when the page loads.
- To replay it, re-insert the element.
- The `--zdb-paper` and `--zdb-acc` custom properties on the root `<svg>` set
  the colours.
- With `prefers-reduced-motion`, the SVG shows the finished logo without
  animating.
