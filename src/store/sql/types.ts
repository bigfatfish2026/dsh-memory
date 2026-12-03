/**
 * SQL 定义层用到的表形状（2026-12-03，t-mx71b0xm-4fsi）。
 * 只写仓储真正读写的列；完整 28 表形状在类型生成完成前先按需补。
 */
export interface MetaTable {
  key: string;
  value: string | null;
}

export interface StoreDb {
  meta: MetaTable;
}
