// Study guides in results/. README.md is the guide's first page and each name adds a page beside it.
const guides = {
  'strategy-study': [],
  finder: [],
  ingestion: [
    'selection-during-writes', '64-kib-spans', 'growing-traces', 'batching', 'backlog-680-spans',
    'macos-disk-writes', 'cursor-closes', 'storage-after-vacuum', 'postgresql-s3-reads',
  ],
  'archive-read-outcomes': ['sdk-retries', 'retry-timing'],
  retrieval: ['export', 'live', 'coverage'],
};

// Markdown source to published route.
export const guideRoutes = new Map(Object.entries(guides).flatMap(([guide, pages]) => [
  [`results/${guide}/README.md`, `guides/${guide}/`],
  ...pages.map(page => [`results/${guide}/${page}.md`, `guides/${guide}/${page}/`]),
]));
