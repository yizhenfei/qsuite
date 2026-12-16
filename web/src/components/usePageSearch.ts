import { useEffect, useState } from 'react';

export function usePageSearch(size = 50) {
  const [search, setSearch] = useState('');
  const [q, setQuery] = useState('');
  const [page, setPage] = useState(0);
  useEffect(() => {
    if (search.trim() === q) return;
    const timer = window.setTimeout(() => {
      setQuery(search.trim());
      setPage(0);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search, q]);
  return { search, setSearch, q: q || undefined, page, setPage, offset: page * size };
}
