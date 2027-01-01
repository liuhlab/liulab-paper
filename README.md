# liulab-paper

Shared paper, supplement, and author store for the Liu Lab.

## Set it up

This repo uses [pixi](https://pixi.sh) and nothing else — no pip, no conda, no uv.
Clone it, then:

```bash
pixi install
```

## Use it

```python
from labpaper import greet

print(greet("lab"))
```

The same thing from a shell:

```bash
pixi run labpaper greet lab
```

## Check your work

```bash
pixi run check
```

That runs the linters, the type checker and the tests. It reports every failure at once, so read to
the bottom before you fix anything.

## Read the docs

When this repo is public, its site is at <https://liuhlab.github.io/liulab-paper/>.
Build it yourself with `pixi run docs-build`.

## Set up your agent

Skills for coding agents live in `skills/`. Link them into each agent's own folder:

```bash
python skills/install.py --target all
```

The lab's shared skills come as a Claude Code plugin. Add it once per machine:

```text
/plugin marketplace add liuhlab/liulab-skills
/plugin install lab@liulab
```
