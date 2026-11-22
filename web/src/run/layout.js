// A run's tasks form a tree: every child has exactly one parent, the task that
// spawned it. Leaves take consecutive columns from left to right, and each
// parent sits centred over its first and last child, so subtrees never
// overlap. The page draws nodes as HTML and only the edges as SVG.
export const NODE = { width: 216, height: 104, gapX: 20, gapY: 52 };

export function layoutTree(run) {
  const empty = { nodes: [], edges: [], width: 0, height: 0 };
  if (!run.rootId || !run.tasks[run.rootId]) return empty;

  const step = NODE.width + NODE.gapX;
  const row = NODE.height + NODE.gapY;
  const positions = new Map();
  let column = 0;
  let deepest = 0;

  const place = (id, depth) => {
    deepest = Math.max(deepest, depth);
    const children = run.tasks[id].children.filter((child) => run.tasks[child] && !positions.has(child));
    let x;
    if (children.length === 0) {
      x = column * step;
      column += 1;
    } else {
      positions.set(id, null); // claim the node before descending, so a bad parent link cannot loop
      const xs = children.map((child) => place(child, depth + 1));
      x = (xs[0] + xs[xs.length - 1]) / 2;
    }
    positions.set(id, { x, y: depth * row });
    return x;
  };
  place(run.rootId, 0);

  const nodes = [];
  const edges = [];
  for (const [id, position] of positions) {
    nodes.push({ id, ...position });
    for (const child of run.tasks[id].children) {
      const to = positions.get(child);
      if (!to) continue;
      const x1 = position.x + NODE.width / 2;
      const y1 = position.y + NODE.height;
      const x2 = to.x + NODE.width / 2;
      const y2 = to.y;
      const bend = NODE.gapY / 2;
      edges.push({ from: id, to: child, path: `M ${x1} ${y1} C ${x1} ${y1 + bend}, ${x2} ${y2 - bend}, ${x2} ${y2}` });
    }
  }
  return { nodes, edges, width: column * step - NODE.gapX, height: (deepest + 1) * row - NODE.gapY };
}
