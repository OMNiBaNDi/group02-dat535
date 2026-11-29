# DAT535 — Group 02

We use PySpark to identify sustained periods of elevated ozone at McAdory, Alabama, in 2025 and describe the temperatures recorded during those periods at nearby Alabaster. The pipeline produces a catalogue of ozone periods and a monthly table showing how much observation coverage supports the results.

- [Final project](final_project/README.md) — pipeline overview, verified results, setup, and run commands.
- [Pipeline notebook](final_project/notebooks/pipeline.ipynb) — the Bronze, Silver, and Gold implementation.
- [Completed labs](labs/) — historical learning material from Labs 1–3.

Final-project workflows are in `.github/workflows/`. They run the development
pipeline, pull-request checks and production pipeline. The final-project README
describes these workflows.

The lab workflows are preserved as `.yml.example` files under
`.github/workflows/`. They are inactive reference examples.
Lab documentation and examples retain their original paths and commands.
