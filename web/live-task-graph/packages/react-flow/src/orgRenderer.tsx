import type { ReactNode } from 'react';
import { parse } from 'orga';

export type OrgAstNode = {
  type?: string;
  level?: number;
  value?: string;
  style?: string;
  name?: string;
  params?: string[];
  ordered?: boolean;
  keyword?: string;
  key?: string;
  children?: OrgAstNode[];
  path?: { protocol?: string; value?: string };
};

export type OrgParser = (source: string) => OrgAstNode;

export const defaultOrgParser: OrgParser = (source) => parse(source) as OrgAstNode;

function renderInline(nodes: OrgAstNode[] | undefined, keyPrefix: string): ReactNode[] {
  if (!nodes?.length) return [];
  return nodes.map((node, index) => {
    const key = `${keyPrefix}-${index}`;
    if (node.type === 'stars' || node.type === 'list.item.bullet' || node.type === 'opening' || node.type === 'closing') {
      return null;
    }
    if (node.type === 'newline') {
      return <span key={key}> </span>;
    }
    if (node.type === 'todo') {
      return (
        <span key={key} className="ltg-org-todo">
          {node.keyword ?? node.value ?? ''}
        </span>
      );
    }
    if (node.type === 'link') {
      const href = node.path?.value ?? '#';
      const labelNodes = (node.children ?? []).filter(
        (child) => child.type !== 'opening' && child.type !== 'closing' && child.type !== 'link.path',
      );
      const safeHref = /^https?:\/\/|^mailto:|^\//i.test(href) ? href : undefined;
      if (safeHref) {
        return (
          <a key={key} className="ltg-org-link" href={safeHref} target="_blank" rel="noreferrer">
            {labelNodes.length ? renderInline(labelNodes, key) : href}
          </a>
        );
      }
      return (
        <code key={key} className="ltg-org-code">
          {labelNodes.length ? renderInline(labelNodes, key) : href}
        </code>
      );
    }
    if (node.type === 'text') {
      const text = node.value ?? '';
      switch (node.style) {
        case 'bold':
          return <strong key={key}>{text}</strong>;
        case 'italic':
          return <em key={key}>{text}</em>;
        case 'code':
        case 'verbatim':
          return (
            <code key={key} className="ltg-org-code">
              {text}
            </code>
          );
        case 'underline':
          return <u key={key}>{text}</u>;
        case 'strikeThrough':
          return <del key={key}>{text}</del>;
        default:
          return <span key={key}>{text}</span>;
      }
    }
    if (Array.isArray(node.children)) {
      return <span key={key}>{renderInline(node.children, key)}</span>;
    }
    return node.value ? <span key={key}>{node.value}</span> : null;
  });
}

function renderTable(table: OrgAstNode, keyPrefix: string): ReactNode {
  const rows = (table.children ?? []).filter((child) => child.type === 'table.row');
  const hasHr = (table.children ?? []).some((child) => child.type === 'table.hr');
  const headerRow = hasHr ? rows[0] : undefined;
  const bodyRows = hasHr ? rows.slice(1) : rows;
  const cellsOf = (row: OrgAstNode) => (row.children ?? []).filter((cell) => cell.type === 'table.cell');

  return (
    <div key={keyPrefix} className="ltg-org-table-wrap">
      <table className="ltg-org-table">
        {headerRow && (
          <thead>
            <tr>
              {cellsOf(headerRow).map((cell, ci) => (
                <th key={`${keyPrefix}-h-${ci}`}>{renderInline(cell.children, `${keyPrefix}-h-${ci}`)}</th>
              ))}
            </tr>
          </thead>
        )}
        <tbody>
          {bodyRows.map((row, ri) => (
            <tr key={`${keyPrefix}-r-${ri}`}>
              {cellsOf(row).map((cell, ci) => (
                <td key={`${keyPrefix}-r-${ri}-c-${ci}`}>
                  {renderInline(cell.children, `${keyPrefix}-r-${ri}-c-${ci}`)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function renderBlock(node: OrgAstNode, keyPrefix: string): ReactNode {
  switch (node.type) {
    case 'emptyLine':
    case 'newline':
      return null;
    case 'keyword': {
      const k = (node.key ?? '').toUpperCase();
      if (k === 'TITLE') {
        return (
          <h2 key={keyPrefix} className="ltg-org-title">
            {node.value}
          </h2>
        );
      }
      if (!node.key && !node.value) return null;
      return (
        <div key={keyPrefix} className="ltg-org-keyword">
          <span className="ltg-org-keyword-key">#{node.key}:</span> {node.value}
        </div>
      );
    }
    case 'headline': {
      const level = Math.min(6, Math.max(1, node.level ?? 2));
      const Tag = (`h${level}` as 'h1' | 'h2' | 'h3' | 'h4' | 'h5' | 'h6');
      return (
        <Tag key={keyPrefix} className={`ltg-org-heading ltg-org-h${level}`}>
          {renderInline(node.children, keyPrefix)}
        </Tag>
      );
    }
    case 'section':
      return (
        <section key={keyPrefix} className="ltg-org-section">
          {(node.children ?? []).map((child, idx) => renderBlock(child, `${keyPrefix}-s-${idx}`))}
        </section>
      );
    case 'paragraph':
      return (
        <p key={keyPrefix} className="ltg-org-p">
          {renderInline(node.children, keyPrefix)}
        </p>
      );
    case 'list': {
      const ListTag = node.ordered ? 'ol' : 'ul';
      return (
        <ListTag key={keyPrefix} className="ltg-org-list">
          {(node.children ?? []).map((item, idx) => {
            if (item.type === 'list.item') {
              return (
                <li key={`${keyPrefix}-li-${idx}`} className="ltg-org-li">
                  {renderInline(item.children, `${keyPrefix}-li-${idx}`)}
                </li>
              );
            }
            return renderBlock(item, `${keyPrefix}-l-${idx}`);
          })}
        </ListTag>
      );
    }
    case 'block': {
      const lang = node.params?.[0] ?? node.name ?? '';
      return (
        <div key={keyPrefix} className="ltg-org-codeblock">
          {lang && <span className="ltg-org-codeblock-lang">{lang}</span>}
          <pre>
            <code>{node.value ?? ''}</code>
          </pre>
        </div>
      );
    }
    case 'table':
      return renderTable(node, keyPrefix);
    case 'drawer': {
      const drawerLines = (node.children ?? [])
        .filter((child) => child.type !== 'drawer.begin' && child.type !== 'drawer.end')
        .map((child) => child.value ?? '')
        .filter((line) => line.trim().length > 0);
      if (!drawerLines.length) return null;
      return (
        <details key={keyPrefix} className="ltg-org-drawer">
          <summary>{node.name ? `:${node.name}:` : ':PROPERTIES:'}</summary>
          <pre>{drawerLines.join('\n')}</pre>
        </details>
      );
    }
    default:
      if (Array.isArray(node.children)) {
        return <div key={keyPrefix}>{node.children.map((child, idx) => renderBlock(child, `${keyPrefix}-c-${idx}`))}</div>;
      }
      return null;
  }
}

export type OrgRendererProps = {
  source: string;
  parser?: OrgParser;
  emptyText?: string;
  className?: string;
};

export function OrgRenderer({
  source,
  parser = defaultOrgParser,
  emptyText = '暂无 Org 文档内容。',
  className,
}: OrgRendererProps) {
  if (!source.trim()) {
    return (
      <div className={`ltg-org-empty ${className ?? ''}`} data-testid="org-renderer-empty">
        <p className="ltg-muted">{emptyText}</p>
      </div>
    );
  }
  const ast = parser(source);
  return (
    <article className={`ltg-org-doc ${className ?? ''}`} data-testid="org-renderer">
      {(ast.children ?? []).map((child, idx) => renderBlock(child, `org-${idx}`))}
    </article>
  );
}
