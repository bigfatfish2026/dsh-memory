# S3 撤回演练（P0-1 / P0-2 修复后）

> 口径时点：11-28 前 sqlite 时代（文中 memory.db / sqlite3 命令按当时写；2026-12-03 起事实源是 pg schema memory，库文件已删）。

- 时间：2026-11-28T12:36:36.780Z
- 生产库：~/fatfish/memory/memory.db
- 合并前备份（对照）：~/fatfish/memory/backup/memory-before-person-s3-2026-11-28T08-02-55.db
- 临时副本：/tmp/dsh-undo-rehearsal-4d61YU
- run：s3_mx04hsm1，合并 33 步

## 指标

- 撤回：本 run 33 步中成功 33；先撤了本 run 之后压在相同实体上的 2 步（164,163）
- 丢挂载：0（对比范围：33 步 evidence 的 576 个挂载键；合并前 2227 行，撤后 2227 行）
- 复活：0
- 覆盖人工编辑：0
- origin 漂移：442（老 evidence 没记 origin，写回空串）

## 撞挂载的步

| mergeId | 撞键数 | 撤回 |
| ---: | ---: | --- |
| 130 | 8 | ok |
| 131 | 3 | ok |
| 132 | 1 | ok |
| 134 | 2 | ok |
| 135 | 20 | ok |
| 137 | 1 | ok |
| 138 | 1 | ok |
| 139 | 4 | ok |
| 140 | 2 | ok |
| 141 | 3 | ok |
| 142 | 3 | ok |
| 143 | 1 | ok |
| 144 | 16 | ok |
| 145 | 14 | ok |
| 146 | 14 | ok |
| 151 | 1 | ok |

## 抽查 3 步：撤回后挂载行

### merge 130（src 138 → dst 99，evidence 挂载键 50 个）

| 来源 | entity | memory_id | role | status | origin |
| --- | ---: | --- | --- | --- | --- |
| 合并前 | 1 | m_mvo1zx4h_bk6v | about | merged |  |
| 合并前 | 99 | m_mvo1zx4h_bk6v | about | merged |  |
| 合并前 | 137 | m_mvo1zx4h_bk6v | about | merged |  |
| 合并前 | 138 | m_mvo1zx4h_bk6v | about | merged |  |
| 合并前 | 1 | m_mvvxph71_o2c7 | about | archived |  |
| 合并前 | 138 | m_mvvxph71_o2c7 | about | archived |  |
| 合并前 | 1472 | m_mvvxph71_o2c7 | about | archived |  |
| 合并前 | 1 | m_mvvxtglc_ym7p | about | merged |  |
| 合并前 | 138 | m_mvvxtglc_ym7p | about | merged |  |
| 合并前 | 1472 | m_mvvxtglc_ym7p | about | merged |  |
| 合并前 | 1 | m_mvvxtgr0_rhpe | about | archived |  |
| 合并前 | 138 | m_mvvxtgr0_rhpe | about | archived |  |
| 合并前 | 1530 | m_mvvxtgr0_rhpe | about | archived |  |
| 合并前 | 1 | m_mvvxtguq_zsat | about | merged |  |
| 合并前 | 138 | m_mvvxtguq_zsat | about | merged |  |
| 合并前 | 1472 | m_mvvxtguq_zsat | about | merged |  |
| 合并前 | 19 | m_mvxhb725_vmc1 | about | merged |  |
| 合并前 | 138 | m_mvxhb725_vmc1 | about | merged |  |
| 合并前 | 374 | m_mvxhb725_vmc1 | about | merged |  |
| 合并前 | 138 | m_mvxhb7k5_jz8n | about | merged |  |
| 合并前 | 153 | m_mvxhb7k5_jz8n | about | merged |  |
| 合并前 | 1678 | m_mvxhb7k5_jz8n | about | merged |  |
| 合并前 | 138 | m_mvybke9c_od53 | about | merged |  |
| 合并前 | 153 | m_mvybke9c_od53 | about | merged |  |
| 合并前 | 430 | m_mvybke9c_od53 | about | merged |  |
| 合并前 | 99 | m_mvybkegv_kacm | about | merged |  |
| 合并前 | 138 | m_mvybkegv_kacm | about | merged |  |
| 合并前 | 212 | m_mvybkegv_kacm | about | merged |  |
| 合并前 | 1675 | m_mvybkegv_kacm | about | merged |  |
| 合并前 | 1 | m_mvytii0e_xfb8 | about | archived |  |
| 合并前 | 138 | m_mvytii0e_xfb8 | about | archived |  |
| 合并前 | 1472 | m_mvytii0e_xfb8 | about | archived |  |
| 合并前 | 138 | m_mvz6wqbz_8cr2 | about | archived |  |
| 合并前 | 374 | m_mvz6wqbz_8cr2 | about | archived |  |
| 合并前 | 376 | m_mvz6wqbz_8cr2 | about | archived |  |
| 合并前 | 19 | m_mvzqwjwo_ox4v | about | archived |  |
| 合并前 | 138 | m_mvzqwjwo_ox4v | about | archived |  |
| 合并前 | 153 | m_mvzqwjwo_ox4v | about | archived |  |
| 合并前 | 374 | m_mvzqwjwo_ox4v | about | archived |  |
| 合并前 | 1678 | m_mvzqwjwo_ox4v | about | archived |  |
| 合并前 | 99 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 138 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 153 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 212 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 376 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 430 | m_mvzqwk7f_9hk0 | about | archived |  |
| 合并前 | 19 | m_mvzqxzza_btiz | about | active |  |
| 合并前 | 138 | m_mvzqxzza_btiz | about | active |  |
| 合并前 | 374 | m_mvzqxzza_btiz | about | active |  |
| 合并前 | 138 | m_mvzqy017_l6gv | about | active |  |
| 合并前 | 153 | m_mvzqy017_l6gv | about | active |  |
| 合并前 | 374 | m_mvzqy017_l6gv | about | active |  |
| 合并前 | 138 | m_mvzqy02p_js0t | about | active |  |
| 合并前 | 153 | m_mvzqy02p_js0t | about | active |  |
| 合并前 | 374 | m_mvzqy02p_js0t | about | active |  |
| 合并前 | 138 | m_mw16lz8e_fn6l | about | active |  |
| 合并前 | 1472 | m_mw16lz8e_fn6l | about | active |  |
| 合并前 | 1488 | m_mw16lz8e_fn6l | about | active |  |
| 合并前 | 1489 | m_mw16lz8e_fn6l | about | active |  |
| 合并前 | 138 | m_mw16lzap_59e9 | about | merged |  |
| 合并前 | 1472 | m_mw16lzap_59e9 | about | merged |  |
| 合并前 | 1492 | m_mw16lzap_59e9 | about | merged |  |
| 合并前 | 1493 | m_mw16lzap_59e9 | about | merged |  |
| 合并前 | 1494 | m_mw16lzap_59e9 | about | merged |  |
| 合并前 | 138 | m_mw16lzcq_ae7f | about | merged |  |
| 合并前 | 1472 | m_mw16lzcq_ae7f | about | merged |  |
| 合并前 | 1495 | m_mw16lzcq_ae7f | about | merged |  |
| 合并前 | 1496 | m_mw16lzcq_ae7f | about | merged |  |
| 合并前 | 138 | m_mw16lzer_rfdr | about | merged |  |
| 合并前 | 1472 | m_mw16lzer_rfdr | about | merged |  |
| 合并前 | 1497 | m_mw16lzer_rfdr | about | merged |  |
| 合并前 | 1498 | m_mw16lzer_rfdr | about | merged |  |
| 合并前 | 138 | m_mw16lzgv_glpi | about | merged |  |
| 合并前 | 746 | m_mw16lzgv_glpi | about | merged |  |
| 合并前 | 1472 | m_mw16lzgv_glpi | about | merged |  |
| 合并前 | 1499 | m_mw16lzgv_glpi | about | merged |  |
| 合并前 | 138 | m_mw1nqkdy_twah | about | active |  |
| 合并前 | 746 | m_mw1nqkdy_twah | about | active |  |
| 合并前 | 1472 | m_mw1nqkdy_twah | about | active |  |
| 合并前 | 1499 | m_mw1nqkdy_twah | about | active |  |
| 合并前 | 138 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1472 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1492 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1493 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1494 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1495 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1496 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1497 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 1498 | m_mw2m364f_35ax | about | archived |  |
| 合并前 | 138 | m_mw2m3f3r_c1qd | about | archived |  |
| 合并前 | 376 | m_mw2m3f3r_c1qd | about | archived |  |
| 合并前 | 994 | m_mw2m3f3r_c1qd | about | archived |  |
| 合并前 | 138 | m_mw2m3fcq_no97 | about | archived |  |
| 合并前 | 376 | m_mw2m3fcq_no97 | about | archived |  |
| 合并前 | 430 | m_mw2m3fcq_no97 | about | archived |  |
| 合并前 | 1839 | m_mw2m3fcq_no97 | about | archived |  |
| 合并前 | 138 | m_mw2m3ffy_ionv | about | archived |  |
| 合并前 | 376 | m_mw2m3ffy_ionv | about | archived |  |
| 合并前 | 2171 | m_mw2m3ffy_ionv | about | archived |  |
| 合并前 | 99 | m_mw4zabsb_0tmp | about | archived |  |
| 合并前 | 138 | m_mw4zabsb_0tmp | about | archived |  |
| 合并前 | 212 | m_mw4zabsb_0tmp | about | archived |  |
| 合并前 | 432 | m_mw4zabsb_0tmp | about | archived |  |
| 合并前 | 1675 | m_mw4zabsb_0tmp | about | archived |  |
| 合并前 | 99 | m_mw5xzarp_davf | about | active |  |
| 合并前 | 138 | m_mw5xzarp_davf | about | active |  |
| 合并前 | 2251 | m_mw5xzarp_davf | about | active |  |
| 合并前 | 99 | m_mw6wz7bk_6qmw | about | active |  |
| 合并前 | 138 | m_mw6wz7bk_6qmw | about | active |  |
| 合并前 | 212 | m_mw6wz7bk_6qmw | about | active |  |
| 合并前 | 432 | m_mw6wz7bk_6qmw | about | active |  |
| 合并前 | 1675 | m_mw6wz7bk_6qmw | about | active |  |
| 合并前 | 138 | m_mw6x5q4p_gwpc | about | active |  |
| 合并前 | 374 | m_mw6x5q4p_gwpc | about | active |  |
| 合并前 | 376 | m_mw6x5q4p_gwpc | about | active |  |
| 合并前 | 138 | m_mw6x5qaw_kqqv | about | merged |  |
| 合并前 | 374 | m_mw6x5qaw_kqqv | about | merged |  |
| 合并前 | 376 | m_mw6x5qaw_kqqv | about | merged |  |
| 合并前 | 138 | m_mw8tz1nl_4qge | about | archived |  |
| 合并前 | 376 | m_mw8tz1nl_4qge | about | archived |  |
| 合并前 | 430 | m_mw8tz1nl_4qge | about | archived |  |
| 合并前 | 1839 | m_mw8tz1nl_4qge | about | archived |  |
| 合并前 | 138 | m_mw8tz1w1_za36 | about | active |  |
| 合并前 | 376 | m_mw8tz1w1_za36 | about | active |  |
| 合并前 | 430 | m_mw8tz1w1_za36 | about | active |  |
| 合并前 | 1839 | m_mw8tz1w1_za36 | about | active |  |
| 合并前 | 138 | m_mw9ewvn7_77yk | about | active |  |
| 合并前 | 2300 | m_mw9ewvn7_77yk | about | active |  |
| 合并前 | 2301 | m_mw9ewvn7_77yk | about | active |  |
| 合并前 | 1 | m_mwa9hl0r_3erg | about | merged |  |
| 合并前 | 138 | m_mwa9hl0r_3erg | about | merged |  |
| 合并前 | 1472 | m_mwa9hl0r_3erg | about | merged |  |
| 合并前 | 1 | m_mwa9hla5_dakh | about | active |  |
| 合并前 | 138 | m_mwa9hla5_dakh | about | active |  |
| 合并前 | 1472 | m_mwa9hla5_dakh | about | active |  |
| 合并前 | 1 | m_mwa9hlhk_vvz4 | about | active |  |
| 合并前 | 138 | m_mwa9hlhk_vvz4 | about | active |  |
| 合并前 | 1472 | m_mwa9hlhk_vvz4 | about | active |  |
| 合并前 | 1 | m_mwa9hlqa_d51x | about | archived |  |
| 合并前 | 138 | m_mwa9hlqa_d51x | about | archived |  |
| 合并前 | 1472 | m_mwa9hlqa_d51x | about | archived |  |
| 合并前 | 1 | m_mwa9hlyb_jpr8 | about | active |  |
| 合并前 | 138 | m_mwa9hlyb_jpr8 | about | active |  |
| 合并前 | 1472 | m_mwa9hlyb_jpr8 | about | active |  |
| 合并前 | 138 | m_mwa9u3u3_us3o | about | merged |  |
| 合并前 | 376 | m_mwa9u3u3_us3o | about | merged |  |
| 合并前 | 2171 | m_mwa9u3u3_us3o | about | merged |  |
| 合并前 | 1 | m_mwb74pi4_soig | about | active |  |
| 合并前 | 138 | m_mwb74pi4_soig | about | active |  |
| 合并前 | 1472 | m_mwb74pi4_soig | about | active |  |
| 合并前 | 1478 | m_mwb74pi4_soig | about | active |  |
| 合并前 | 1 | m_mwb7tk0i_c7f1 | about | active |  |
| 合并前 | 138 | m_mwb7tk0i_c7f1 | about | active |  |
| 合并前 | 1472 | m_mwb7tk0i_c7f1 | about | active |  |
| 合并前 | 138 | m_mwd2qqck_ilkw | about | active |  |
| 合并前 | 374 | m_mwd2qqck_ilkw | about | active |  |
| 合并前 | 376 | m_mwd2qqck_ilkw | about | active |  |
| 合并前 | 2171 | m_mwd2qqck_ilkw | about | active |  |
| 合并前 | 138 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1472 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1492 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1493 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1494 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1495 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1496 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1497 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 1498 | m_mwe2od3m_sy42 | about | active |  |
| 合并前 | 23 | m_mwf1cklt_5xsw | about | active | agent |
| 合并前 | 102 | m_mwf1cklt_5xsw | about | active | agent |
| 合并前 | 138 | m_mwf1cklt_5xsw | about | active | agent |
| 合并前 | 153 | m_mwf1cklt_5xsw | about | active | agent |
| 合并前 | 1 | m_mwf754qx_PVmD | about | active | agent |
| 合并前 | 99 | m_mwf754qx_PVmD | about | active | agent |
| 合并前 | 138 | m_mwf754qx_PVmD | about | active | agent |
| 合并前 | 1472 | m_mwf754qx_PVmD | about | active | agent |
| 合并前 | 138 | m_mwid0nmd_4jd1 | about | active | agent |
| 合并前 | 152 | m_mwid0nmd_4jd1 | about | active | agent |
| 合并前 | 2292 | m_mwid0nmd_4jd1 | about | active | agent |
| 合并前 | 3871 | m_mwid0nmd_4jd1 | about | active | agent |
| 合并前 | 138 | m_mwovkeko_rrqk | about | active | rule |
| 合并前 | 212 | m_mwovkeko_rrqk | about | active | rule |
| 合并前 | 267 | m_mwovkeko_rrqk | about | active | rule |
| 合并前 | 299 | m_mwovkeko_rrqk | about | active | rule |
| 合并前 | 99 | m_mwwmbev1_tbcy | about | active | agent |
| 合并前 | 138 | m_mwwmbev1_tbcy | about | active | agent |
| 合并前 | 2251 | m_mwwmbev1_tbcy | about | active | agent |
| 合并前 | 7307 | m_mwwmbev1_tbcy | about | active | agent |
| 合并前 | 137 | m_mwzy0uju_d0fy | about | active | agent |
| 合并前 | 138 | m_mwzy0uju_d0fy | about | active | rule |
| 合并前 | 141 | m_mwzy0uju_d0fy | about | active | rule |
| 合并前 | 1914 | m_mwzy0uju_d0fy | about | active | agent |
| 合并前 | 6630 | m_mwzy0uju_d0fy | about | active | rule |
| 合并前 | 6843 | m_mwzy0uju_d0fy | about | active | rule |
| 撤后 | 1 | m_mvo1zx4h_bk6v | about | merged |  |
| 撤后 | 99 | m_mvo1zx4h_bk6v | about | merged |  |
| 撤后 | 137 | m_mvo1zx4h_bk6v | about | merged |  |
| 撤后 | 138 | m_mvo1zx4h_bk6v | about | merged |  |
| 撤后 | 1 | m_mvvxph71_o2c7 | about | archived |  |
| 撤后 | 138 | m_mvvxph71_o2c7 | about | archived |  |
| 撤后 | 1472 | m_mvvxph71_o2c7 | about | archived |  |
| 撤后 | 1 | m_mvvxtglc_ym7p | about | merged |  |
| 撤后 | 138 | m_mvvxtglc_ym7p | about | merged |  |
| 撤后 | 1472 | m_mvvxtglc_ym7p | about | merged |  |
| 撤后 | 1 | m_mvvxtgr0_rhpe | about | archived |  |
| 撤后 | 138 | m_mvvxtgr0_rhpe | about | archived |  |
| 撤后 | 1530 | m_mvvxtgr0_rhpe | about | archived |  |
| 撤后 | 1 | m_mvvxtguq_zsat | about | merged |  |
| 撤后 | 138 | m_mvvxtguq_zsat | about | merged |  |
| 撤后 | 1472 | m_mvvxtguq_zsat | about | merged |  |
| 撤后 | 19 | m_mvxhb725_vmc1 | about | merged |  |
| 撤后 | 138 | m_mvxhb725_vmc1 | about | merged |  |
| 撤后 | 374 | m_mvxhb725_vmc1 | about | merged |  |
| 撤后 | 138 | m_mvxhb7k5_jz8n | about | merged |  |
| 撤后 | 153 | m_mvxhb7k5_jz8n | about | merged |  |
| 撤后 | 1678 | m_mvxhb7k5_jz8n | about | merged |  |
| 撤后 | 138 | m_mvybke9c_od53 | about | merged |  |
| 撤后 | 153 | m_mvybke9c_od53 | about | merged |  |
| 撤后 | 430 | m_mvybke9c_od53 | about | merged |  |
| 撤后 | 99 | m_mvybkegv_kacm | about | merged |  |
| 撤后 | 138 | m_mvybkegv_kacm | about | merged |  |
| 撤后 | 212 | m_mvybkegv_kacm | about | merged |  |
| 撤后 | 1675 | m_mvybkegv_kacm | about | merged |  |
| 撤后 | 1 | m_mvytii0e_xfb8 | about | archived |  |
| 撤后 | 138 | m_mvytii0e_xfb8 | about | archived |  |
| 撤后 | 1472 | m_mvytii0e_xfb8 | about | archived |  |
| 撤后 | 138 | m_mvz6wqbz_8cr2 | about | archived |  |
| 撤后 | 374 | m_mvz6wqbz_8cr2 | about | archived |  |
| 撤后 | 376 | m_mvz6wqbz_8cr2 | about | archived |  |
| 撤后 | 19 | m_mvzqwjwo_ox4v | about | archived |  |
| 撤后 | 138 | m_mvzqwjwo_ox4v | about | archived |  |
| 撤后 | 153 | m_mvzqwjwo_ox4v | about | archived |  |
| 撤后 | 374 | m_mvzqwjwo_ox4v | about | archived |  |
| 撤后 | 1678 | m_mvzqwjwo_ox4v | about | archived |  |
| 撤后 | 99 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 138 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 153 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 212 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 376 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 430 | m_mvzqwk7f_9hk0 | about | archived |  |
| 撤后 | 19 | m_mvzqxzza_btiz | about | active |  |
| 撤后 | 138 | m_mvzqxzza_btiz | about | active |  |
| 撤后 | 374 | m_mvzqxzza_btiz | about | active |  |
| 撤后 | 138 | m_mvzqy017_l6gv | about | active |  |
| 撤后 | 153 | m_mvzqy017_l6gv | about | active |  |
| 撤后 | 374 | m_mvzqy017_l6gv | about | active |  |
| 撤后 | 138 | m_mvzqy02p_js0t | about | active |  |
| 撤后 | 153 | m_mvzqy02p_js0t | about | active |  |
| 撤后 | 374 | m_mvzqy02p_js0t | about | active |  |
| 撤后 | 138 | m_mw16lz8e_fn6l | about | active |  |
| 撤后 | 1472 | m_mw16lz8e_fn6l | about | active |  |
| 撤后 | 1488 | m_mw16lz8e_fn6l | about | active |  |
| 撤后 | 1489 | m_mw16lz8e_fn6l | about | active |  |
| 撤后 | 138 | m_mw16lzap_59e9 | about | merged |  |
| 撤后 | 1472 | m_mw16lzap_59e9 | about | merged |  |
| 撤后 | 1492 | m_mw16lzap_59e9 | about | merged |  |
| 撤后 | 1493 | m_mw16lzap_59e9 | about | merged |  |
| 撤后 | 1494 | m_mw16lzap_59e9 | about | merged |  |
| 撤后 | 138 | m_mw16lzcq_ae7f | about | merged |  |
| 撤后 | 1472 | m_mw16lzcq_ae7f | about | merged |  |
| 撤后 | 1495 | m_mw16lzcq_ae7f | about | merged |  |
| 撤后 | 1496 | m_mw16lzcq_ae7f | about | merged |  |
| 撤后 | 138 | m_mw16lzer_rfdr | about | merged |  |
| 撤后 | 1472 | m_mw16lzer_rfdr | about | merged |  |
| 撤后 | 1497 | m_mw16lzer_rfdr | about | merged |  |
| 撤后 | 1498 | m_mw16lzer_rfdr | about | merged |  |
| 撤后 | 138 | m_mw16lzgv_glpi | about | merged |  |
| 撤后 | 746 | m_mw16lzgv_glpi | about | merged |  |
| 撤后 | 1472 | m_mw16lzgv_glpi | about | merged |  |
| 撤后 | 1499 | m_mw16lzgv_glpi | about | merged |  |
| 撤后 | 138 | m_mw1nqkdy_twah | about | active |  |
| 撤后 | 746 | m_mw1nqkdy_twah | about | active |  |
| 撤后 | 1472 | m_mw1nqkdy_twah | about | active |  |
| 撤后 | 1499 | m_mw1nqkdy_twah | about | active |  |
| 撤后 | 138 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1472 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1492 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1493 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1494 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1495 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1496 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1497 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 1498 | m_mw2m364f_35ax | about | archived |  |
| 撤后 | 138 | m_mw2m3f3r_c1qd | about | archived |  |
| 撤后 | 376 | m_mw2m3f3r_c1qd | about | archived |  |
| 撤后 | 994 | m_mw2m3f3r_c1qd | about | archived |  |
| 撤后 | 138 | m_mw2m3fcq_no97 | about | archived |  |
| 撤后 | 376 | m_mw2m3fcq_no97 | about | archived |  |
| 撤后 | 430 | m_mw2m3fcq_no97 | about | archived |  |
| 撤后 | 1839 | m_mw2m3fcq_no97 | about | archived |  |
| 撤后 | 138 | m_mw2m3ffy_ionv | about | archived |  |
| 撤后 | 376 | m_mw2m3ffy_ionv | about | archived |  |
| 撤后 | 2171 | m_mw2m3ffy_ionv | about | archived |  |
| 撤后 | 99 | m_mw4zabsb_0tmp | about | archived |  |
| 撤后 | 138 | m_mw4zabsb_0tmp | about | archived |  |
| 撤后 | 212 | m_mw4zabsb_0tmp | about | archived |  |
| 撤后 | 432 | m_mw4zabsb_0tmp | about | archived |  |
| 撤后 | 1675 | m_mw4zabsb_0tmp | about | archived |  |
| 撤后 | 99 | m_mw5xzarp_davf | about | active |  |
| 撤后 | 138 | m_mw5xzarp_davf | about | active |  |
| 撤后 | 2251 | m_mw5xzarp_davf | about | active |  |
| 撤后 | 99 | m_mw6wz7bk_6qmw | about | active |  |
| 撤后 | 138 | m_mw6wz7bk_6qmw | about | active |  |
| 撤后 | 212 | m_mw6wz7bk_6qmw | about | active |  |
| 撤后 | 432 | m_mw6wz7bk_6qmw | about | active |  |
| 撤后 | 1675 | m_mw6wz7bk_6qmw | about | active |  |
| 撤后 | 138 | m_mw6x5q4p_gwpc | about | active |  |
| 撤后 | 374 | m_mw6x5q4p_gwpc | about | active |  |
| 撤后 | 376 | m_mw6x5q4p_gwpc | about | active |  |
| 撤后 | 138 | m_mw6x5qaw_kqqv | about | merged |  |
| 撤后 | 374 | m_mw6x5qaw_kqqv | about | merged |  |
| 撤后 | 376 | m_mw6x5qaw_kqqv | about | merged |  |
| 撤后 | 138 | m_mw8tz1nl_4qge | about | archived |  |
| 撤后 | 376 | m_mw8tz1nl_4qge | about | archived |  |
| 撤后 | 430 | m_mw8tz1nl_4qge | about | archived |  |
| 撤后 | 1839 | m_mw8tz1nl_4qge | about | archived |  |
| 撤后 | 138 | m_mw8tz1w1_za36 | about | active |  |
| 撤后 | 376 | m_mw8tz1w1_za36 | about | active |  |
| 撤后 | 430 | m_mw8tz1w1_za36 | about | active |  |
| 撤后 | 1839 | m_mw8tz1w1_za36 | about | active |  |
| 撤后 | 138 | m_mw9ewvn7_77yk | about | active |  |
| 撤后 | 2300 | m_mw9ewvn7_77yk | about | active |  |
| 撤后 | 2301 | m_mw9ewvn7_77yk | about | active |  |
| 撤后 | 1 | m_mwa9hl0r_3erg | about | merged |  |
| 撤后 | 138 | m_mwa9hl0r_3erg | about | merged |  |
| 撤后 | 1472 | m_mwa9hl0r_3erg | about | merged |  |
| 撤后 | 1 | m_mwa9hla5_dakh | about | active |  |
| 撤后 | 138 | m_mwa9hla5_dakh | about | active |  |
| 撤后 | 1472 | m_mwa9hla5_dakh | about | active |  |
| 撤后 | 1 | m_mwa9hlhk_vvz4 | about | active |  |
| 撤后 | 138 | m_mwa9hlhk_vvz4 | about | active |  |
| 撤后 | 1472 | m_mwa9hlhk_vvz4 | about | active |  |
| 撤后 | 1 | m_mwa9hlqa_d51x | about | archived |  |
| 撤后 | 138 | m_mwa9hlqa_d51x | about | archived |  |
| 撤后 | 1472 | m_mwa9hlqa_d51x | about | archived |  |
| 撤后 | 1 | m_mwa9hlyb_jpr8 | about | active |  |
| 撤后 | 138 | m_mwa9hlyb_jpr8 | about | active |  |
| 撤后 | 1472 | m_mwa9hlyb_jpr8 | about | active |  |
| 撤后 | 138 | m_mwa9u3u3_us3o | about | merged |  |
| 撤后 | 376 | m_mwa9u3u3_us3o | about | merged |  |
| 撤后 | 2171 | m_mwa9u3u3_us3o | about | merged |  |
| 撤后 | 1 | m_mwb74pi4_soig | about | active |  |
| 撤后 | 138 | m_mwb74pi4_soig | about | active |  |
| 撤后 | 1472 | m_mwb74pi4_soig | about | active |  |
| 撤后 | 1478 | m_mwb74pi4_soig | about | active |  |
| 撤后 | 1 | m_mwb7tk0i_c7f1 | about | active |  |
| 撤后 | 138 | m_mwb7tk0i_c7f1 | about | active |  |
| 撤后 | 1472 | m_mwb7tk0i_c7f1 | about | active |  |
| 撤后 | 138 | m_mwd2qqck_ilkw | about | active |  |
| 撤后 | 374 | m_mwd2qqck_ilkw | about | active |  |
| 撤后 | 376 | m_mwd2qqck_ilkw | about | active |  |
| 撤后 | 2171 | m_mwd2qqck_ilkw | about | active |  |
| 撤后 | 138 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1472 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1492 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1493 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1494 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1495 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1496 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1497 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 1498 | m_mwe2od3m_sy42 | about | active |  |
| 撤后 | 23 | m_mwf1cklt_5xsw | about | active | agent |
| 撤后 | 102 | m_mwf1cklt_5xsw | about | active | agent |
| 撤后 | 138 | m_mwf1cklt_5xsw | about | active |  |
| 撤后 | 153 | m_mwf1cklt_5xsw | about | active | agent |
| 撤后 | 1 | m_mwf754qx_PVmD | about | active | agent |
| 撤后 | 99 | m_mwf754qx_PVmD | about | active | agent |
| 撤后 | 138 | m_mwf754qx_PVmD | about | active |  |
| 撤后 | 1472 | m_mwf754qx_PVmD | about | active | agent |
| 撤后 | 138 | m_mwid0nmd_4jd1 | about | active |  |
| 撤后 | 152 | m_mwid0nmd_4jd1 | about | active | agent |
| 撤后 | 2292 | m_mwid0nmd_4jd1 | about | active | agent |
| 撤后 | 3871 | m_mwid0nmd_4jd1 | about | active | agent |
| 撤后 | 138 | m_mwovkeko_rrqk | about | active |  |
| 撤后 | 212 | m_mwovkeko_rrqk | about | active | rule |
| 撤后 | 267 | m_mwovkeko_rrqk | about | active | rule |
| 撤后 | 299 | m_mwovkeko_rrqk | about | active | rule |
| 撤后 | 99 | m_mwwmbev1_tbcy | about | active | agent |
| 撤后 | 138 | m_mwwmbev1_tbcy | about | active |  |
| 撤后 | 2251 | m_mwwmbev1_tbcy | about | active | agent |
| 撤后 | 7307 | m_mwwmbev1_tbcy | about | active | agent |
| 撤后 | 137 | m_mwzy0uju_d0fy | about | active |  |
| 撤后 | 138 | m_mwzy0uju_d0fy | about | active |  |
| 撤后 | 141 | m_mwzy0uju_d0fy | about | active | rule |
| 撤后 | 1914 | m_mwzy0uju_d0fy | about | active |  |
| 撤后 | 6630 | m_mwzy0uju_d0fy | about | active |  |
| 撤后 | 6843 | m_mwzy0uju_d0fy | about | active |  |

### merge 140（src 139 → dst 141，evidence 挂载键 7 个）

| 来源 | entity | memory_id | role | status | origin |
| --- | ---: | --- | --- | --- | --- |
| 合并前 | 1 | m_mvo21elb_04s4 | about | merged |  |
| 合并前 | 89 | m_mvo21elb_04s4 | about | merged |  |
| 合并前 | 139 | m_mvo21elb_04s4 | about | merged |  |
| 合并前 | 140 | m_mvo21elb_04s4 | about | merged |  |
| 合并前 | 139 | m_mvtidxmo_jbyf | about | active |  |
| 合并前 | 704 | m_mvtidxmo_jbyf | about | active |  |
| 合并前 | 98 | m_mwvnh1h3_cwa5 | about | active | rule |
| 合并前 | 99 | m_mwvnh1h3_cwa5 | about | active | rule |
| 合并前 | 139 | m_mwvnh1h3_cwa5 | about | active | agent |
| 合并前 | 141 | m_mwvnh1h3_cwa5 | about | active | rule |
| 合并前 | 838 | m_mwvnh1h3_cwa5 | about | active | rule |
| 合并前 | 7122 | m_mwvnh1h3_cwa5 | about | active | agent |
| 合并前 | 98 | m_mwwnv9hd_4u2m | about | active | agent |
| 合并前 | 99 | m_mwwnv9hd_4u2m | about | active | agent |
| 合并前 | 139 | m_mwwnv9hd_4u2m | about | active | agent |
| 合并前 | 1093 | m_mwwnv9hd_4u2m | about | active | agent |
| 合并前 | 99 | m_mwzijfmy_j4r1 | about | active | agent |
| 合并前 | 139 | m_mwzijfmy_j4r1 | about | active | agent |
| 合并前 | 98 | m_mwzxgo96_v0fl | about | active | rule |
| 合并前 | 99 | m_mwzxgo96_v0fl | about | active | agent |
| 合并前 | 139 | m_mwzxgo96_v0fl | about | active | agent |
| 合并前 | 838 | m_mwzxgo96_v0fl | about | active | rule |
| 合并前 | 994 | m_mwzxgo96_v0fl | about | active | rule |
| 合并前 | 1093 | m_mwzxgo96_v0fl | about | active | rule |
| 合并前 | 89 | m_mwzxgqll_viy3 | about | active | rule |
| 合并前 | 99 | m_mwzxgqll_viy3 | about | active | rule |
| 合并前 | 137 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 139 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 140 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 703 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 1118 | m_mwzxgqll_viy3 | about | active | rule |
| 合并前 | 1938 | m_mwzxgqll_viy3 | about | active | rule |
| 合并前 | 6630 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 6843 | m_mwzxgqll_viy3 | about | active | agent |
| 合并前 | 7840 | m_mwzxgqll_viy3 | about | active | agent |
| 撤后 | 1 | m_mvo21elb_04s4 | about | merged |  |
| 撤后 | 89 | m_mvo21elb_04s4 | about | merged |  |
| 撤后 | 139 | m_mvo21elb_04s4 | about | merged |  |
| 撤后 | 140 | m_mvo21elb_04s4 | about | merged |  |
| 撤后 | 139 | m_mvtidxmo_jbyf | about | active |  |
| 撤后 | 704 | m_mvtidxmo_jbyf | about | active |  |
| 撤后 | 98 | m_mwvnh1h3_cwa5 | about | active |  |
| 撤后 | 99 | m_mwvnh1h3_cwa5 | about | active | rule |
| 撤后 | 139 | m_mwvnh1h3_cwa5 | about | active |  |
| 撤后 | 141 | m_mwvnh1h3_cwa5 | about | active | rule |
| 撤后 | 838 | m_mwvnh1h3_cwa5 | about | active | rule |
| 撤后 | 7122 | m_mwvnh1h3_cwa5 | about | active | agent |
| 撤后 | 98 | m_mwwnv9hd_4u2m | about | active |  |
| 撤后 | 99 | m_mwwnv9hd_4u2m | about | active | agent |
| 撤后 | 139 | m_mwwnv9hd_4u2m | about | active |  |
| 撤后 | 1093 | m_mwwnv9hd_4u2m | about | active | agent |
| 撤后 | 99 | m_mwzijfmy_j4r1 | about | active | agent |
| 撤后 | 139 | m_mwzijfmy_j4r1 | about | active |  |
| 撤后 | 98 | m_mwzxgo96_v0fl | about | active |  |
| 撤后 | 99 | m_mwzxgo96_v0fl | about | active | agent |
| 撤后 | 139 | m_mwzxgo96_v0fl | about | active |  |
| 撤后 | 838 | m_mwzxgo96_v0fl | about | active | rule |
| 撤后 | 994 | m_mwzxgo96_v0fl | about | active |  |
| 撤后 | 1093 | m_mwzxgo96_v0fl | about | active | rule |
| 撤后 | 89 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 99 | m_mwzxgqll_viy3 | about | active | rule |
| 撤后 | 137 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 139 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 140 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 703 | m_mwzxgqll_viy3 | about | active | agent |
| 撤后 | 1118 | m_mwzxgqll_viy3 | about | active | rule |
| 撤后 | 1938 | m_mwzxgqll_viy3 | about | active | rule |
| 撤后 | 6630 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 6843 | m_mwzxgqll_viy3 | about | active |  |
| 撤后 | 7840 | m_mwzxgqll_viy3 | about | active | agent |

### merge 151（src 6546 → dst 6008，evidence 挂载键 1 个）

| 来源 | entity | memory_id | role | status | origin |
| --- | ---: | --- | --- | --- | --- |
| 合并前 | 754 | m_mwtrbfrh_vfl2 | about | active | rule |
| 合并前 | 2485 | m_mwtrbfrh_vfl2 | about | active | rule |
| 合并前 | 6008 | m_mwtrbfrh_vfl2 | about | active | rule |
| 合并前 | 6510 | m_mwtrbfrh_vfl2 | about | active | rule |
| 合并前 | 6546 | m_mwtrbfrh_vfl2 | about | active | agent |
| 撤后 | 754 | m_mwtrbfrh_vfl2 | about | active | rule |
| 撤后 | 2485 | m_mwtrbfrh_vfl2 | about | active | rule |
| 撤后 | 6008 | m_mwtrbfrh_vfl2 | about | active | rule |
| 撤后 | 6510 | m_mwtrbfrh_vfl2 | about | active | rule |
| 撤后 | 6546 | m_mwtrbfrh_vfl2 | about | active |  |
