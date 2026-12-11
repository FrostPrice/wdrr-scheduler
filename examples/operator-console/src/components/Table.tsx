import type { Key, ReactNode } from 'react';

export function Table<Row>({ columns, rows, rowKey, empty, label, selected }: {
  columns: [label: string, render: (row: Row) => ReactNode][];
  rows: readonly Row[];
  rowKey: (row: Row) => Key;
  empty: string;
  label: string;
  selected?: Key;
}) {
  if (!rows.length) return <p className="empty">{empty}</p>;
  return <div className="table-scroll" role="region" aria-label={label} tabIndex={0}><table>
    <thead><tr>{columns.map(([label]) => <th key={label} scope="col">{label}</th>)}</tr></thead>
    <tbody>{rows.map(row => <tr key={rowKey(row)} className={selected === rowKey(row) ? 'selected-row' : undefined}>{columns.map(([label, render]) =>
      <td key={label}>{render(row)}</td>
    )}</tr>)}</tbody>
  </table></div>;
}
