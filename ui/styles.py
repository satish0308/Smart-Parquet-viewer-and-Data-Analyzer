"""Modern CSS and design system for Data Studio Pro (Multi-Page Parquet & CSV Analytics)."""

STYLES = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600&display=swap');

:root {
    --brand-primary: #6366f1;
    --brand-secondary: #8b5cf6;
    --brand-accent: #06b6d4;
    --brand-pink: #ec4899;
}

body {
    font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif !important;
    background-color: #f8fafc;
    color: #1e293b;
    transition: background-color 0.25s ease, color 0.25s ease;
}

.body--dark {
    background-color: #0b0f19 !important;
    color: #f1f5f9 !important;
}

/* Sidebar Navigation Items */
.nav-item {
    display: flex;
    align-items: center;
    gap: 0.75rem;
    padding: 0.65rem 1rem;
    border-radius: 0.75rem;
    font-size: 0.875rem;
    font-weight: 600;
    color: #64748b;
    transition: all 0.2s ease;
    cursor: pointer;
    user-select: none;
    margin-bottom: 0.25rem;
}

.body--dark .nav-item {
    color: #94a3b8;
}

.nav-item:hover {
    background-color: #f1f5f9;
    color: #4f46e5;
    transform: translateX(3px);
}

.body--dark .nav-item:hover {
    background-color: #1e293b;
    color: #a5b4fc;
}

.nav-item-active {
    background: linear-gradient(135deg, rgba(99, 102, 241, 0.12) 0%, rgba(139, 92, 246, 0.08) 100%) !important;
    color: #4f46e5 !important;
    font-weight: 700 !important;
    border-left: 3px solid #6366f1 !important;
}

.body--dark .nav-item-active {
    background: linear-gradient(135deg, rgba(99, 102, 241, 0.22) 0%, rgba(139, 92, 246, 0.14) 100%) !important;
    color: #a5b4fc !important;
    border-left: 3px solid #818cf8 !important;
}

/* Brand Gradients */
.brand-gradient {
    background: linear-gradient(135deg, #4f46e5 0%, #7c3aed 50%, #db2777 100%);
}

.brand-gradient-text {
    background: linear-gradient(135deg, #4f46e5 0%, #7c3aed 50%, #db2777 100%);
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
}

.brand-badge {
    background: linear-gradient(135deg, rgba(79, 70, 229, 0.15) 0%, rgba(124, 58, 237, 0.15) 100%);
    border: 1px solid rgba(99, 102, 241, 0.3);
    color: #6366f1;
}

.body--dark .brand-badge {
    background: linear-gradient(135deg, rgba(99, 102, 241, 0.25) 0%, rgba(139, 92, 246, 0.25) 100%);
    border: 1px solid rgba(129, 140, 248, 0.4);
    color: #a5b4fc;
}

/* Modern Glass & Surface Cards */
.modern-card {
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-radius: 1rem;
    box-shadow: 0 1px 3px 0 rgba(0, 0, 0, 0.05), 0 1px 2px -1px rgba(0, 0, 0, 0.05);
    transition: all 0.2s cubic-bezier(0.16, 1, 0.3, 1);
}

.body--dark .modern-card {
    background: #111827;
    border: 1px solid #1f2937;
    box-shadow: 0 4px 20px -2px rgba(0, 0, 0, 0.5);
}

/* Metric KPI Card */
.metric-box {
    position: relative;
    overflow: hidden;
    padding: 1.1rem 1.25rem;
    border-radius: 0.875rem;
    border: 1px solid #e2e8f0;
    background: #ffffff;
    transition: all 0.2s ease;
}

.body--dark .metric-box {
    background: #131b2e;
    border-color: #1e293b;
}

.metric-box:hover {
    border-color: #818cf8;
    box-shadow: 0 10px 20px -5px rgba(99, 102, 241, 0.12);
}

.body--dark .metric-box:hover {
    border-color: #6366f1;
    box-shadow: 0 10px 20px -5px rgba(99, 102, 241, 0.25);
}

.metric-icon-bubble {
    width: 40px;
    height: 40px;
    border-radius: 10px;
    display: flex;
    align-items: center;
    justify-content: center;
}

/* Dataset Item in Multi-File Hub */
.dataset-item {
    padding: 1rem 1.25rem;
    border-radius: 0.875rem;
    border: 1px solid #e2e8f0;
    background: #ffffff;
    transition: all 0.2s cubic-bezier(0.16, 1, 0.3, 1);
    position: relative;
    cursor: pointer;
    overflow: hidden;
    word-break: break-word;
}

.body--dark .dataset-item {
    background: #131b2e;
    border-color: #1e293b;
}

.dataset-item:hover {
    border-color: #818cf8;
    transform: translateY(-2px);
    box-shadow: 0 6px 16px -2px rgba(99, 102, 241, 0.15);
}

.body--dark .dataset-item:hover {
    border-color: #6366f1;
    box-shadow: 0 6px 16px -2px rgba(99, 102, 241, 0.3);
}

.dataset-item-active {
    border: 2px solid #6366f1 !important;
    background: linear-gradient(135deg, rgba(99, 102, 241, 0.08) 0%, rgba(139, 92, 246, 0.04) 100%) !important;
    box-shadow: 0 8px 24px -4px rgba(99, 102, 241, 0.22) !important;
}

.body--dark .dataset-item-active {
    background: linear-gradient(135deg, rgba(99, 102, 241, 0.16) 0%, rgba(139, 92, 246, 0.08) 100%) !important;
    box-shadow: 0 8px 24px -4px rgba(99, 102, 241, 0.4) !important;
}

/* Format Badges */
.badge-parquet {
    background: rgba(99, 102, 241, 0.15) !important;
    border: 1px solid rgba(99, 102, 241, 0.35) !important;
    color: #4f46e5 !important;
}
.body--dark .badge-parquet {
    background: rgba(129, 140, 248, 0.2) !important;
    border-color: rgba(129, 140, 248, 0.4) !important;
    color: #a5b4fc !important;
}

.badge-csv {
    background: rgba(16, 185, 129, 0.15) !important;
    border: 1px solid rgba(16, 185, 129, 0.35) !important;
    color: #059669 !important;
}
.body--dark .badge-csv {
    background: rgba(16, 185, 129, 0.2) !important;
    border-color: rgba(52, 211, 153, 0.4) !important;
    color: #34d399 !important;
}

.badge-excel {
    background: rgba(16, 185, 129, 0.15) !important;
    border: 1px solid rgba(16, 185, 129, 0.35) !important;
    color: #10b981 !important;
}
.body--dark .badge-excel {
    background: rgba(16, 185, 129, 0.2) !important;
    border-color: rgba(52, 211, 153, 0.4) !important;
    color: #34d399 !important;
}

.badge-json {
    background: rgba(245, 158, 11, 0.15) !important;
    border: 1px solid rgba(245, 158, 11, 0.35) !important;
    color: #d97706 !important;
}
.body--dark .badge-json {
    background: rgba(245, 158, 11, 0.2) !important;
    border-color: rgba(251, 191, 36, 0.4) !important;
    color: #fbbf24 !important;
}

/* Staged Uploader Styling */
.q-uploader {
    width: 100% !important;
    border-radius: 1rem !important;
    border: 2px dashed #cbd5e1 !important;
    box-shadow: none !important;
    background: rgba(248, 250, 252, 0.6) !important;
    transition: all 0.2s ease !important;
}

.body--dark .q-uploader {
    border-color: #334155 !important;
    background: rgba(17, 24, 39, 0.4) !important;
}

.q-uploader:hover {
    border-color: #6366f1 !important;
    background: rgba(99, 102, 241, 0.05) !important;
}

.q-uploader__header {
    background: transparent !important;
    color: inherit !important;
    border-bottom: 1px solid #e2e8f0 !important;
}

.body--dark .q-uploader__header {
    border-bottom: 1px solid #1f2937 !important;
}

.q-uploader__list {
    background: transparent !important;
    max-height: 180px !important;
    overflow-y: auto !important;
}

/* Modern Tables */
.q-table__container {
    border-radius: 1rem !important;
    border: 1px solid #e2e8f0 !important;
    background: #ffffff !important;
    box-shadow: none !important;
}

.body--dark .q-table__container {
    border-color: #1f2937 !important;
    background: #111827 !important;
}

.q-table thead tr th {
    font-weight: 700 !important;
    font-size: 0.75rem !important;
    letter-spacing: 0.05em !important;
    text-transform: uppercase !important;
    color: #64748b !important;
    background: #f8fafc !important;
    border-bottom: 2px solid #e2e8f0 !important;
    padding: 12px 16px !important;
}

.body--dark .q-table thead tr th {
    background: #0f172a !important;
    color: #94a3b8 !important;
    border-bottom: 2px solid #1e293b !important;
}

.q-table tbody tr {
    transition: background-color 0.15s ease !important;
}

.q-table tbody tr:hover {
    background-color: #f1f5f9 !important;
}

.body--dark .q-table tbody tr:hover {
    background-color: #1e293b !important;
}

.q-table tbody td {
    padding: 10px 16px !important;
    font-size: 0.875rem !important;
    border-bottom: 1px solid #f1f5f9 !important;
}

.body--dark .q-table tbody td {
    border-bottom: 1px solid #1f2937 !important;
}

/* Code & SQL editor area */
.sql-editor-container {
    font-family: 'JetBrains Mono', 'Fira Code', Consolas, monospace !important;
    border-radius: 0.75rem;
    border: 1px solid #cbd5e1;
    overflow: hidden;
}

.body--dark .sql-editor-container {
    border-color: #334155;
}

/* Buttons */
.modern-btn-primary {
    background: linear-gradient(135deg, #4f46e5 0%, #6366f1 100%) !important;
    color: white !important;
    font-weight: 600 !important;
    border-radius: 0.75rem !important;
    box-shadow: 0 4px 12px rgba(99, 102, 241, 0.3) !important;
    transition: all 0.2s ease !important;
}

.modern-btn-primary:hover {
    transform: translateY(-1px) !important;
    box-shadow: 0 6px 16px rgba(99, 102, 241, 0.4) !important;
}

/* Custom Scrollbars */
::-webkit-scrollbar {
    width: 7px;
    height: 7px;
}

::-webkit-scrollbar-track {
    background: transparent;
}

::-webkit-scrollbar-thumb {
    background: #cbd5e1;
    border-radius: 4px;
}

.body--dark ::-webkit-scrollbar-thumb {
    background: #334155;
}

::-webkit-scrollbar-thumb:hover {
    background: #94a3b8;
}

.body--dark ::-webkit-scrollbar-thumb:hover {
    background: #475569;
}

/* Excel++ Workbook Sheet Tabs */
.sheet-tab {
    display: inline-flex;
    align-items: center;
    gap: 0.5rem;
    padding: 0.4rem 0.85rem;
    border-radius: 0.65rem 0.65rem 0 0;
    font-size: 0.75rem;
    font-weight: 600;
    color: #64748b;
    background: #f1f5f9;
    border: 1px solid #e2e8f0;
    border-bottom: none;
    cursor: pointer;
    transition: all 0.15s ease;
    user-select: none;
}

.body--dark .sheet-tab {
    background: #111827;
    border-color: #1f2937;
    color: #94a3b8;
}

.sheet-tab:hover {
    background: #e2e8f0;
    color: #334155;
}

.body--dark .sheet-tab:hover {
    background: #1e293b;
    color: #e2e8f0;
}

.sheet-tab-active {
    background: #ffffff !important;
    color: #4f46e5 !important;
    font-weight: 700 !important;
    border-top: 2.5px solid #6366f1 !important;
    box-shadow: 0 -2px 10px rgba(99, 102, 241, 0.1) !important;
}

.body--dark .sheet-tab-active {
    background: #172033 !important;
    color: #818cf8 !important;
    border-top: 2.5px solid #818cf8 !important;
    box-shadow: 0 -2px 12px rgba(99, 102, 241, 0.25) !important;
}

/* Excel++ Formula Bar */
.formula-bar-box {
    display: flex;
    align-items: center;
    border-radius: 0.75rem;
    background: #ffffff;
    border: 1px solid #cbd5e1;
    transition: all 0.2s ease;
}

.body--dark .formula-bar-box {
    background: #111827;
    border-color: #1f2937;
}

.formula-bar-box:focus-within {
    border-color: #6366f1;
    box-shadow: 0 0 0 3px rgba(99, 102, 241, 0.15);
}

/* AG Grid Fullscreen Theme Enhancement */
.ag-theme-quartz, .ag-theme-quartz-dark, .ag-theme-alpine, .ag-theme-alpine-dark {
    font-family: 'Plus Jakarta Sans', sans-serif !important;
    border-radius: 0.85rem !important;
    overflow: hidden !important;
    --ag-header-background-color: #f8fafc !important;
    --ag-header-foreground-color: #475569 !important;
    --ag-odd-row-background-color: rgba(248, 250, 252, 0.5) !important;
}

.body--dark .ag-theme-quartz, .body--dark .ag-theme-quartz-dark,
.body--dark .ag-theme-alpine, .body--dark .ag-theme-alpine-dark {
    --ag-header-background-color: #0d1322 !important;
    --ag-header-foreground-color: #94a3b8 !important;
    --ag-background-color: #0f172a !important;
    --ag-odd-row-background-color: rgba(15, 23, 42, 0.6) !important;
    --ag-border-color: #1e293b !important;
}

/* Compact Spreadsheet Density */
.compact-grid .ag-cell {
    font-size: 0.78rem !important;
    padding-left: 6px !important;
    padding-right: 6px !important;
}
.compact-grid .ag-header-cell-text {
    font-size: 0.75rem !important;
}
.compact-grid .ag-floating-filter-input input {
    font-size: 0.75rem !important;
    padding: 2px 4px !important;
}
</style>
"""
