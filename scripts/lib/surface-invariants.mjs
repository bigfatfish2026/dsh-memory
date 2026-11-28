/**
 * entity_surface 四条不变式（docs/dsh-memory-entity-dedup-2026-11-14.md §3.2）。
 *
 * 原先是 scripts/apply-entity-surface.mjs 里的导出函数。抽到 lib 有两个原因：
 *   1) 人物索引脚本（apply-person-schema.mjs）也要在迁移前后跑同一组断言；
 *   2) 那个脚本顶层读 process.argv 并可能 process.exit，导入它会把 CLI 主流程也带起来。
 * 纯读：只跑 SELECT，不写库、不改任何行。
 */

/** 四条不变式。每条返回 {id, name, ok, detail, rows}。 */
export function verifySurface(db) {
  const out = [];
  const q = (sql, ...args) => db.prepare(sql).all(...args);

  // A1 一个 norm 只能指一个 entity_id（同 norm 多行 surface 允许，指向必须一致）。
  const a1 = q(`SELECT norm, count(DISTINCT entity_id) n FROM entity_surface
                GROUP BY norm HAVING n > 1`);
  out.push({
    id: 'A1',
    name: '一个 norm 只指一个 entity_id（同 norm 可有多行原文）',
    ok: a1.length === 0,
    rows: a1.length,
    detail: a1.length ? JSON.stringify(a1.slice(0, 20)) : 'ok',
  });

  // A2 surface 指向合法：实体存在、不指 merged 墓碑、archived 与 needs_review 双向对齐、unmapped 对齐。
  const a2 = [];
  a2.push(...q(`SELECT s.surface, s.entity_id FROM entity_surface s
                LEFT JOIN entities e ON e.id = s.entity_id
                WHERE s.entity_id <> 0 AND (e.id IS NULL OR e.status = 'merged')`));
  a2.push(...q(`SELECT s.surface, s.entity_id FROM entity_surface s
                JOIN entities e ON e.id = s.entity_id
                WHERE e.status = 'archived' AND s.flag <> 'needs_review'`));
  a2.push(...q(`SELECT s.surface, s.entity_id FROM entity_surface s
                JOIN entities e ON e.id = s.entity_id
                WHERE s.flag = 'needs_review' AND e.status <> 'archived'`));
  a2.push(...q(`SELECT s.surface, s.entity_id FROM entity_surface s
                WHERE (s.entity_id = 0) <> (s.flag = 'unmapped')`));
  out.push({
    id: 'A2',
    name: 'surface 指向有效实体（active；archived↔needs_review 双向；unmapped↔entity_id=0）',
    ok: a2.length === 0,
    rows: a2.length,
    detail: a2.length ? JSON.stringify(a2.slice(0, 10)) : 'ok',
  });

  // A3 memory_entity 只指 active 实体；mem_count 与挂载行数零漂移。
  const a3 = q(`SELECT me.memory_id, me.entity_id FROM memory_entity me
                LEFT JOIN entities e ON e.id = me.entity_id
                WHERE e.id IS NULL OR e.status = 'merged'`);
  const drift = q(`SELECT e.id, e.mem_count,
                          (SELECT count(*) FROM memory_entity me WHERE me.entity_id = e.id) real_count
                   FROM entities e
                   WHERE e.mem_count <> (SELECT count(*) FROM memory_entity me WHERE me.entity_id = e.id)`);
  out.push({
    id: 'A3',
    name: 'memory_entity 只指 active 实体，mem_count 零漂移',
    ok: a3.length === 0 && drift.length === 0,
    rows: a3.length + drift.length,
    detail: a3.length || drift.length ? JSON.stringify({ orphans: a3.slice(0, 10), drift: drift.slice(0, 10) }) : 'ok',
  });

  // A4 路径写法的 norm 必须含 /，禁止 basename 折叠（R8 废除）。
  const a4 = q(`SELECT norm, surface FROM entity_surface
                WHERE instr(surface, '/') > 0
                  AND surface NOT LIKE '@%'
                  AND instr(norm, '/') = 0`);
  const collapsed = q(`SELECT norm, surface FROM entity_surface
                       WHERE instr(surface, '/') > 0
                         AND norm = substr(surface, instr(surface, '/') + 1)`);
  out.push({
    id: 'A4',
    name: '路径写法 norm 保留全路径（含 /），无 basename 折叠',
    ok: a4.length === 0 && collapsed.length === 0,
    rows: a4.length + collapsed.length,
    detail: a4.length || collapsed.length ? JSON.stringify([...a4, ...collapsed].slice(0, 10)) : 'ok',
  });
  return out;
}
