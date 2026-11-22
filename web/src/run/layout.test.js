import { describe, expect, it } from 'vitest';
import { layoutTree, NODE } from './layout.js';

function tree(shape) {
  const tasks = {};
  for (const [id, children] of Object.entries(shape)) tasks[id] = { id, children };
  return { rootId: 'root', tasks };
}

describe('the tree layout', () => {
  it('centres a parent over its children and puts each level on its own row', () => {
    const { nodes, edges } = layoutTree(tree({ root: ['a', 'b', 'c'], a: [], b: [], c: [] }));
    const at = Object.fromEntries(nodes.map((node) => [node.id, node]));
    expect(at.root.x).toBe(at.b.x);
    expect(at.a.y).toBe(NODE.height + NODE.gapY);
    expect(at.a.x).toBeLessThan(at.b.x);
    expect(edges).toHaveLength(3);
  });

  it('never overlaps two nodes on the same row', () => {
    const { nodes } = layoutTree(tree({ root: ['a', 'b'], a: ['a1', 'a2', 'a3'], b: ['b1'], a1: [], a2: [], a3: [], b1: [] }));
    const rows = Map.groupBy(nodes, (node) => node.y);
    for (const row of rows.values()) {
      const xs = row.map((node) => node.x).sort((left, right) => left - right);
      for (let i = 1; i < xs.length; i += 1) expect(xs[i] - xs[i - 1]).toBeGreaterThanOrEqual(NODE.width);
    }
  });

  it('draws nothing before the run has a root, and survives a bad parent link', () => {
    expect(layoutTree({ rootId: null, tasks: {} }).nodes).toEqual([]);
    const { nodes } = layoutTree(tree({ root: ['a'], a: ['root'] }));
    expect(nodes.map((node) => node.id).sort()).toEqual(['a', 'root']);
  });
});
