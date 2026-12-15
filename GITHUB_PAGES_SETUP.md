# GitHub Pages Setup for Public Data Access

This document explains how the GitHub Pages integration works with this private repository.

## Overview

Even if this repository becomes **private**, the generated CPI data files are automatically published to a **public GitHub Pages site** after each workflow run. This allows the Shopping Prices Comparison Tool to access the latest data without needing access to the private repository.

## How It Works

1. **Workflow Execution**: The Python workflow runs on schedule (14-27th of each month at 07:01) or manually
2. **Data Generation**: `postprocess.py` generates the CSV and Excel files
3. **Main Branch Update**: Files are committed to the main/working branch
4. **GitHub Pages Deployment**: Files are automatically published to the `gh-pages` branch
5. **Public Access**: Files are served publicly via GitHub Pages URL

## GitHub Pages Configuration

### After merging this branch, follow these steps:

1. **Go to Repository Settings** → **Pages**
2. **Source**: Select `Deploy from a branch`
3. **Branch**: Select `gh-pages` as the source branch
4. **Path**: Select `/ (root)`
5. **Save**

GitHub will generate a URL like: `https://<org>.github.io/<repo>/`

### URLs for Data Files

Once deployed, your data files will be accessible at:

```
https://<org>.github.io/<repo>/chained.csv
https://<org>.github.io/<repo>/avgprice.csv
https://<org>.github.io/<repo>/monthly_growth_merged.csv
https://<org>.github.io/<repo>/annual_growth_merged.csv
https://<org>.github.io/<repo>/datadownload.xlsx
```

## Using with Shopping Prices Comparison Tool

Update your tool's configuration to fetch files from these GitHub Pages URLs instead of raw.githubusercontent.com links. This works seamlessly with private repositories.

### Example

**Before:**
```
https://raw.githubusercontent.com/ONSdigital/cpi-items-actions/main/chained.csv
```

**After:**
```
https://onsdigital.github.io/cpi-items-actions/chained.csv
```

## Branch Details

- **Main Branch**: Contains source code and processing scripts (can be private)
- **gh-pages Branch**: Contains only generated data files (served publicly)
  - Automatically created and maintained by the workflow
  - Orphaned branch (no git history ties to main)
  - Only data files are stored here

## Workflow Behavior

The workflow:
1. Runs the existing Python processing on the main branch
2. Commits results to the current branch
3. Creates/updates the `gh-pages` branch with:
   - Generated CSV and Excel files
   - `index.html` - a simple directory page with download links

## Important Notes

- ✅ Works with private repositories
- ✅ Automatically updates after each workflow run
- ✅ Public, stable URLs for external tools
- ✅ No manual publishing required
- ⚠️ GitHub Pages must be enabled in repository settings for this to work
- ⚠️ Initial gh-pages branch will be created on the first workflow run after merging this branch

## Troubleshooting

**Pages not showing up after first run?**
- Check if the gh-pages branch was created
- Verify Pages settings are configured correctly
- Try re-enabling Pages in settings

**404 errors accessing files?**
- Verify the URL matches your repository structure
- Check that gh-pages branch contains the data files
- Ensure Pages is set to deploy from gh-pages branch
