# Data: SANAD (Khaleej subset)

**SANAD: Single-Label Arabic News Articles Dataset for Automatic Text Categorization**

## Source

- Mendeley Data: https://data.mendeley.com/datasets/57zpx667y9 (version 2, DOI `10.17632/57zpx667y9.2`)
- Paper: Einea, Elnagar, Al Debsi, *SANAD: Single-label Arabic News Articles Dataset for automatic text
  categorization*, Data in Brief, 2019. DOI `10.1016/j.dib.2019.104076`
- Authors: Omar Einea, Ashraf Elnagar, Ridhwan Al Debsi (University of Sharjah)

## License

**CC BY 4.0** (as shown on the Mendeley page). Reuse and redistribution are allowed with attribution;
please cite the paper above. `data/sample/` is a small excerpt of the dataset and falls under the same license.

## What we use

SANAD has three portals (190k+ articles, raw and uncleaned): AlKhaleej, AlArabiya, Akhbarona.
Files on the Mendeley page: `Akhbarona.zip` (88.4 MB), `Arabiya.zip` (76.2 MB),
`Khaleej.zip` (66.8 MB), `SANAD_SUBSET.zip` (152 MB).

We use **`Khaleej.zip`** only: 45,500 articles from alkhaleej.ae, **7 balanced categories**
(Culture, Finance, Medical, Politics, Religion, Sports, Tech), **6,500 articles per category**.

## Layout and size

After extraction (checked on the real download):

```
data/raw/Khaleej/
  Culture/   0000.txt 0001.txt ...   (6,500 files)
  Finance/   ...
  Medical/   ...
  Politics/  ...
  Religion/  ...
  Sports/    ...
  Tech/      ...
```

One `.txt` file per article. Zip: 66.8 MB. Extracted: about 172 MB. This is above 50 MB, so it is
never committed (`data/raw/` is git-ignored).

## How to get it

Linux / macOS / Docker:

```bash
bash data/download.sh
```

The automatic link lookup in `download.sh` is untested against the live site. If it fails, download
`Khaleej.zip` from the Mendeley page and put it in `data/raw/`, then run the script again (it extracts it).

Windows (PowerShell, from the repo root):

```powershell
mkdir data/raw
Move-Item $HOME\Downloads\Khaleej.zip data\raw\
Expand-Archive data\raw\Khaleej.zip -DestinationPath data\raw\Khaleej
```

(`Expand-Archive` takes several minutes: it is 45,500 small files.)

## Sample (committed)

`data/sample/<category>/*.txt`: 30 random articles per category (seed 42), 210 files, 0.81 MB.
Rebuild it with:

```bash
python data/make_sample.py data/raw/Khaleej
```

## Serial baseline (reference numbers)

`python src/serial/train_classify.py --data-dir data/raw/Khaleej`
(TF-IDF + Logistic Regression, scikit-learn, one process; stratified 80/20 split, `random_state=42`).
Measured on one team laptop, so hardware-dependent:

| Metric | Value |
|---|---|
| Articles | 45,500 (train 36,400 / test 9,100) |
| Training time | 18.41 s |
| Accuracy | 0.9791 |
| Classification speed | 4,253.7 articles/second |
