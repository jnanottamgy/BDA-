# IEEE conference paper

`airscope_ieee.tex` uses IEEE's official `IEEEtran` class in conference mode (two columns, US Letter).
Every number in the paper comes from `results.tex`, which `make_assets.py` generates from the pipeline outputs in `../output/`.

```bash
python paper/make_assets.py          # figures (fig/*.pdf) and results.tex from output/*.json
cd paper && pdflatex airscope_ieee.tex && pdflatex airscope_ieee.tex
```

To edit online, upload `airscope_ieee_overleaf.zip` to Overleaf (New Project > Upload Project).
