import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import {
  PERSON_TABLES, RELATION_TABLES, RELATION_KINDS, applyPersonSchema, verifyPersonSchema, ensureScopeColumn,
} from '../scripts/apply-person-schema.mjs';
import { seedPersonIndex, isJunkPlayer, PLAYER_ENTITY_OVERRIDES } from '../scripts/seed-person-index.mjs';

/** 最小记忆库：verifySurface 要 entities / entity_surface / memory_entity 三张表。 */
function tmpMemoryDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-person-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(`
    CREATE TABLE entities (
      id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
      etype TEXT NOT NULL DEFAULT 'unknown', aliases_note TEXT NOT NULL DEFAULT '',
      attrs TEXT NOT NULL DEFAULT '{}', first_seen TEXT NOT NULL DEFAULT '',
      last_seen TEXT NOT NULL DEFAULT '', mem_count INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
    CREATE TABLE entity_surface (
      surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
      source TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 0,
      first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
      flag TEXT NOT NULL DEFAULT '', UNIQUE(norm, surface)) WITHOUT ROWID;
    CREATE TABLE memory_entity (
      memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
      ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active',
      attrs TEXT NOT NULL DEFAULT '{}', PRIMARY KEY(memory_id, entity_id, role)) WITHOUT ROWID;
    CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
  `);
  db.close();
  return { dir, dbPath };
}

/** 最小跑团库：只要 chunks(camp_id, text)。 */
function tmpKb(dir, rows) {
  const kbPath = path.join(dir, 'kb.db');
  const db = new DatabaseSync(kbPath);
  db.exec('CREATE TABLE chunks (id INTEGER PRIMARY KEY, camp_id TEXT NOT NULL, text TEXT NOT NULL);');
  const ins = db.prepare('INSERT INTO chunks(camp_id, text) VALUES(?, ?)');
  for (const [camp, text] of rows) ins.run(camp, text);
  db.close();
  return kbPath;
}

function tmpJson(dir, name, doc) {
  const p = path.join(dir, name);
  fs.writeFileSync(p, JSON.stringify(doc));
  return p;
}

test('dry-run 只打印，不建表也不加列', async () => {
  const { dbPath } = tmpMemoryDb();
  const lines = [];
  const out = applyPersonSchema(dbPath, { dryRun: true, logger: (l) => lines.push(l) });
  assert.equal(out.applied, false);
  assert.ok(lines.some((l) => l.includes('CREATE TABLE IF NOT EXISTS person_identifiers')));
  const db = new DatabaseSync(dbPath, { readOnly: true });
  const names = db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().map((r) => r.name);
  db.close();
  for (const t of PERSON_TABLES) assert.equal(names.includes(t), false);
  const again = new DatabaseSync(dbPath, { readOnly: true });
  const cols = again.prepare('PRAGMA table_info(entity_surface)').all().map((c) => c.name);
  again.close();
  assert.equal(cols.includes('scope'), false);
});

test('apply 建三表 + scope 列，二次执行幂等', async () => {
  const { dbPath } = tmpMemoryDb();
  const first = applyPersonSchema(dbPath, { logger: () => {} });
  assert.equal(first.applied, true);
  assert.equal(first.scopeAdded, true);

  const second = applyPersonSchema(dbPath, { logger: () => {} });
  assert.equal(second.applied, true);
  assert.equal(second.scopeAdded, false, '二次执行不应重复 ALTER');

  const report = verifyPersonSchema(dbPath);
  assert.equal(report.integrity, 'ok');
  for (const t of PERSON_TABLES) assert.equal(report.tables[t].exists, true);
  assert.ok(report.tables.person_names.columns.includes('norm'));
  assert.ok(report.tables.person_names.indexes.includes('idx_pname_scope_norm'));
  assert.ok(report.tables.person_plays.indexes.includes('uq_plays'));
  assert.ok(report.invariants.every((r) => r.ok), JSON.stringify(report.invariants));
  assert.equal(report.surface.find((r) => r.id === 'A1').ok, true);
  assert.equal(report.ok, true);
});

test('缺 entity_surface 时 ensureScopeColumn 明确报错', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-person-'));
  const dbPath = path.join(dir, 'm.db');
  const db = new DatabaseSync(dbPath);
  db.exec('CREATE TABLE entities (id INTEGER PRIMARY KEY, norm TEXT UNIQUE);');
  assert.throws(() => ensureScopeColumn(db), /entity_surface 不存在/);
  db.close();
});

test('种子四路 + 鱼鱼按 scope 分离 + 重跑幂等', async () => {
  const { dir, dbPath } = tmpMemoryDb();
  applyPersonSchema(dbPath, { logger: () => {} });
  const db = new DatabaseSync(dbPath);
  // 记忆库里女仆 99 叫「鱼鱼」，Jellyfish 是另一个 person 实体
  db.exec(`
    INSERT INTO entities(id, norm, display, etype) VALUES
      (99, '鱼鱼', '鱼鱼', 'person'),
      (141, 'jellyfish也是鱼', 'Jellyfish也是鱼', 'person');
  `);
  db.close();

  const GROUP = 'C'.repeat(32);
  const JF_KEY = '2'.repeat(32);
  const members = tmpJson(dir, 'members.json', {
    groups: { [GROUP]: { name: '主群' } },
    people: {
      Julia: { name: 'Julia', aliases: [{ scope: 'group', openid: '1'.repeat(32), groupOpenid: GROUP, nickname: '深雪' }] },
      Jellyfish也是鱼: { name: 'Jellyfish也是鱼', aliases: [{ scope: 'group', openid: JF_KEY, groupOpenid: GROUP, nickname: 'Jellyfish也是鱼' }] },
    },
  });
  const pcPlayer = tmpJson(dir, 'pc_player.json', {
    角色A: '鱼鱼',
    角色B: '红白',
    角色C: '前置技能',
  });
  const kb = tmpKb(dir, [
    ['camp1', '旁白。\n角色A|鱼鱼: 走。'],
    ['camp1', '角色B|红白: 停。'],
    ['camp2', '角色A|鱼鱼: 又走。'],
  ]);

  const first = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.equal(first.consistency.chunks, 3);
  assert.equal(first.consistency.chunksWithSpeaker, 3);
  assert.equal(first.consistency.pcPlayerRows, 2);
  assert.equal(first.consistency.rate, 1);

  const q = new DatabaseSync(dbPath, { readOnly: true });
  const idOf = (norm) => Number(q.prepare('SELECT id FROM entities WHERE norm = ?').get(norm)?.id);
  assert.equal(PLAYER_ENTITY_OVERRIDES['鱼鱼'], 'Jellyfish也是鱼');
  assert.equal(
    Number(q.prepare("SELECT entity_id FROM person_identifiers WHERE namespace='sbi:player' AND key='鱼鱼'").get()?.entity_id),
    idOf('jellyfish也是鱼'),
  );
  // 女仆占 global 「鱼鱼」，跑团 scope 下归 Jellyfish：设计稿 §5 的核心案例
  assert.equal(
    Number(q.prepare("SELECT entity_id FROM person_names WHERE scope='global' AND norm='鱼鱼'").get()?.entity_id),
    idOf('鱼鱼'),
  );
  assert.equal(
    Number(q.prepare("SELECT entity_id FROM person_names WHERE scope='c:camp1' AND norm='鱼鱼'").get()?.entity_id),
    idOf('jellyfish也是鱼'),
  );
  assert.ok(
    q.prepare("SELECT 1 FROM person_plays WHERE entity_id=? AND camp_id='camp1' AND role_norm='角色a'").get(idOf('jellyfish也是鱼')),
  );
  assert.ok(q.prepare('SELECT 1 FROM person_identifiers WHERE key=? AND namespace=? AND scope=?').get(JF_KEY, 'qq:group', GROUP));
  assert.equal(q.prepare("SELECT count(*) n FROM person_identifiers WHERE key='前置技能'").get().n, 0);
  assert.equal(isJunkPlayer('前置技能'), true);
  assert.equal(isJunkPlayer('区区的奇妙冒险 [用户]掷骰'), true);
  assert.equal(isJunkPlayer('鱼鱼'), false);
  const countsFirst = Object.fromEntries(
    ['person_identifiers', 'person_names', 'person_plays'].map((t) => [t, Number(q.prepare(`SELECT count(*) n FROM ${t}`).get().n)]),
  );
  q.close();

  const second = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.equal(second.bySource.members.identifiers.inserted, 2);
  const q2 = new DatabaseSync(dbPath, { readOnly: true });
  const countsSecond = Object.fromEntries(
    ['person_identifiers', 'person_names', 'person_plays'].map((t) => [t, Number(q2.prepare(`SELECT count(*) n FROM ${t}`).get().n)]),
  );
  q2.close();
  assert.deepEqual(countsSecond, countsFirst, '重跑不应加行');
  assert.equal(second.removed.identifiers, countsFirst.person_identifiers);
});

test('缺表时种子脚本 fail-loud', async () => {
  const { dbPath } = tmpMemoryDb();
  assert.throws(() => seedPersonIndex(dbPath, { logger: () => {} }), /缺表 person_identifiers/);
});

test('S6：关系两表 + 10 档 kind 种子，重跑幂等，dst_label 至少一个非空', async () => {
  const { dbPath } = tmpMemoryDb();
  applyPersonSchema(dbPath, { logger: () => {} });
  const q = new DatabaseSync(dbPath, { readOnly: true });
  for (const t of RELATION_TABLES) {
    assert.ok(q.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(t), `${t} 要在`);
  }
  const kinds = q.prepare('SELECT kind FROM relation_kinds ORDER BY kind').all().map((r) => String(r.kind));
  assert.equal(kinds.length, RELATION_KINDS.length);
  assert.deepEqual(kinds, RELATION_KINDS.map((k) => k.kind).sort());
  const cols = q.prepare('PRAGMA table_info(person_relations)').all().map((c) => String(c.name));
  assert.ok(cols.includes('dst_label'));
  const idx = q.prepare("PRAGMA index_list('person_relations')").all().map((i) => String(i.name));
  for (const n of ['uq_rel_live', 'idx_rel_dst', 'idx_rel_src', 'idx_rel_kind', 'idx_rel_source']) {
    assert.ok(idx.includes(n), `缺索引 ${n}`);
  }
  q.close();

  const again = applyPersonSchema(dbPath, { logger: () => {} });
  assert.equal(again.applied, true);
  const q2 = new DatabaseSync(dbPath, { readOnly: true });
  assert.equal(Number(q2.prepare('SELECT count(*) AS n FROM relation_kinds').get().n), RELATION_KINDS.length, '重跑不加 kind');
  // CHECK：dst_entity_id 与 dst_label 全空的行插不进去（但可以插一张表里最省事的半行）
  q2.close();
  const db = new DatabaseSync(dbPath);
  db.exec("INSERT INTO entities(id,norm,display,etype) VALUES(1,'a','A','person')");
  assert.throws(() => db.prepare(`INSERT INTO person_relations(src_entity_id,kind,scope,source,created_at,updated_at)
    VALUES(1,'kin','global','manual','','')`).run(), /CHECK constraint failed/);
  db.prepare(`INSERT INTO person_relations(src_entity_id,dst_label,kind,scope,source,created_at,updated_at)
    VALUES(1,'妹妹','kin','global','asserted','','')`).run();
  assert.equal(Number(db.prepare('SELECT count(*) AS n FROM person_relations').get().n), 1);
  db.close();
});

test('S8：person_affect 建表 / 索引 / 版本 3 / UNIQUE 幂等', async () => {
  const { dbPath } = tmpMemoryDb();
  applyPersonSchema(dbPath, { logger: () => {} });
  const q = new DatabaseSync(dbPath, { readOnly: true });
  assert.ok(q.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='person_affect'").get(), 'person_affect 要在');
  const cols = q.prepare('PRAGMA table_info(person_affect)').all().map((c) => String(c.name));
  for (const c of ['id', 'src_entity_id', 'dst_entity_id', 'valence', 'intensity', 'confidence', 'basis', 'evidence', 'algo_version', 'updated_at']) {
    assert.ok(cols.includes(c), `缺列 ${c}`);
  }
  const idx = q.prepare("PRAGMA index_list('person_affect')").all().map((i) => String(i.name));
  assert.ok(idx.includes('idx_affect_src') && idx.includes('idx_affect_dst') && idx.includes('idx_affect_algo'), '索引齐全');
  assert.equal(String(q.prepare("SELECT value FROM meta WHERE key='person_schema_version'").get().value), '3');
  q.close();

  const db = new DatabaseSync(dbPath);
  db.exec("INSERT INTO entities(id,norm,display,etype) VALUES(1,'a','A','person')");
  db.exec("INSERT INTO entities(id,norm,display,etype) VALUES(99,'fish','鱼鱼','person')");
  const ins = db.prepare(`INSERT INTO person_affect(src_entity_id,dst_entity_id,valence,intensity,confidence,basis,evidence,algo_version,updated_at)
    VALUES(1,99,0.5,0.4,'low','x','[]','affect-v1','2026-11-29')`);
  ins.run();
  assert.throws(() => ins.run(), /UNIQUE constraint failed/, 'UNIQUE(src,dst,algo_version) 要生效');
  // 自检五项全过
  const report = verifyPersonSchema(dbPath);
  for (const id of ['P18', 'P19', 'P20', 'P21', 'P22']) {
    const r = report.invariants.find((x) => x.id === id);
    assert.ok(r && r.ok, `${id} 要 ok：${r?.name}`);
  }
  db.close();
});
