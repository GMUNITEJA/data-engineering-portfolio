# Guggi Muniteja | 3D Data Engineering Portfolio

Responsive, static portfolio with an interactive data-pipeline visualization, ETL simulator, professional credentials, and SQL/PySpark learning lab.

## Run locally
Serve the repository root over HTTP (not file://) so the SQLite WebAssembly and worker can load:

```sh
python -m http.server 8000
```

Open http://localhost:8000.

## GitHub Pages deployment
Create or choose a repository, place all these files in its root, and push to the default branch. In Settings > Pages, select Deploy from a branch, select the branch and /(root), then save. Keep the `.nojekyll` file. All static asset paths are relative so the project works under a repository subpath.

The SQL lab uses local SQLite via sql.js/WebAssembly, and the PySpark learning lab is a browser-based simulation, not a live Apache Spark cluster. No backend or API keys are required.

Review the public visibility of the portfolio, portrait and downloadable résumé before enabling public hosting.
