# Data: SANAD

**SANAD: Single-Label Arabic News Articles Dataset for Automatic Text Categorization**

## Source

- Mendeley Data: https://data.mendeley.com/datasets/57zpx667y9 (version 2, DOI `10.17632/57zpx667y9.2`)
- Paper: Einea, Elnagar, Al Debsi, *SANAD: Single-label Arabic News Articles Dataset for automatic text
  categorization*, Data in Brief, 2019. DOI `10.1016/j.dib.2019.104076`
- Authors: Omar Einea, Ashraf Elnagar, Ridhwan Al Debsi (University of Sharjah)

## Content

- Raw Arabic news articles scraped from three portals: **AlKhaleej**, **AlArabiya**, **Akhbarona**
  (190k+ articles in total, kept in raw form: no cleaning or stemming).
- 7 categories: **Culture, Finance, Medical, Politics, Religion, Sports, Tech**.
  AlArabiya has no Religion category (6 categories).
- AlKhaleej is balanced; AlArabiya and Akhbarona are not.
- Expected layout after extraction (per the Mendeley description): one folder per portal,
  each with one sub-folder per category, each holding one text file per article.
  `SANAD_SUBSET` is a balanced benchmark subset with 90% training / 10% testing folders.
  **Confirm the real layout after the first download and update this section.**

## Size

- Full download: **TBD** (fill in the `du -sh data/raw` output after downloading). Far above 50 MB,
  so it is never committed.
- `data/sample/`: 30 articles per category, below 5 MB, committed to Git.

## License

**TBD, verify on the Mendeley page.** The license field did not load when this README was written.
Do not redistribute the full dataset in this repo; only the small sample is included.

## How to get it

```bash
bash data/download.sh      # downloads and extracts into data/raw/ (git-ignored)
python data/make_sample.py data/raw/<portal-folder>   # rebuilds data/sample/
```

`download.sh` has not been tested against the live site yet. If it fails, download the
files manually from the Mendeley page into `data/raw/` and re-run it.
