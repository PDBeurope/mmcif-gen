# mmcif-gen

A versatile command-line tool for generating any mmCIF files from various data sources. This tool can be to create:

1. Metadata mmCIF files (To capture experimental metadata from different facilities)
2. Investigation mmCIF files (like: https://ftp.ebi.ac.uk/pub/databases/msd/fragment_screening/investigations/)

As is standard practice at the Protein Data Bank (PDB) the files generated are given the extension '.CIF' even though the file format is called mmCIF.
More on mmCIF file format can be found here: [mmcif.wwpdb.org/](https://mmcif.wwpdb.org/)

The tool has transformational mapping to convert data as it is stored at various facilities to corresponding catgories and items in mmcif format.

## Installation

Install directly from PyPI:

```bash
pip install mmcif-gen
```

## Usage

### General Options

* `-v`, `--version`: Show the program's version number.

### Main Commands

The tool provides two main commands:

1. `fetch-facility-json`: Fetch facility-specific JSON configuration files
2. `make-mmcif`: Generate mmCIF files using the configurations

### Fetching Facility JSON Files

The JSON operations files determine how the data would be mapped from the original source and translated into mmCIF format.

These files can be written, but can also be fetched from the github repository using simple commands.

```bash
# Fetch configuration for a specific facility
mmcif-gen fetch-facility-json dls-metadata

# Or
mmcif-gen fetch-facility-json xchem_operations

# Or
mmcif-gen fetch-facility-json crims_metadata

# Specify custom output directory
mmcif-gen fetch-facility-json dls-metadata -o ./mapping_operations
```

### Generating metadata mmCIF Files

Currently the valid facilities to generate mmcif files for are `pdbe`, `maxiv`, `dls`, `xchem`, `crims`, and `esrf`.

The general syntax for generating mmCIF files is:

```bash
mmcif-gen make-mmcif <facility> [options]
```

Full list of options:

```
[w3_pdb05@pdb-001 Investigations]$ mmcif-gen make-mmcif --help
usage: mmcif-gen make-mmcif [-h] [--json JSON] [--output-folder OUTPUT_FOLDER]
                            [--id ID]
                            {pdbe,maxiv,dls,xchem,crims,esrf} ...

positional arguments:
  {pdbe,maxiv,dls,xchem,crims,esrf}
                        Specifies facility for which mmcif files will be used
                        for
    pdbe                Parameter requirements for investigation files from
                        PDBe data
    maxiv               Parameter requirements for investigation files from
                        MAX IV data
    dls                 Parameter requirements for creating investigation
                        files from DLS data
    xchem               Parameter requirements for creating investigation
                        files from XChem data
    crims               Parameter requirements for creating mmcif files from
                        CRIMS data
    esrf                Parameter requirements for investigation files from
                        ESRF data

optional arguments:
  -h, --help            show this help message and exit
  --json JSON           Path to transformation JSON file
  --output-folder OUTPUT_FOLDER
                        Output folder for mmCIF files
  --id ID               File identifier
```

Each facility has its own set of required parameters, which can be checked by running the command with the `--help` flag.

```
mmcif-gen make-mmcif pdbe --help
```

#### Example Usage

#### DLS (Diamond Light Source)

```bash
# Using metadata configuration
mmcif-gen make-mmcif --json dls_metadata.json --output-folder ./out --id I_1234 dls --dls-json metadata-from-isypb.json
```

#### XChem

Parameters required

```
$ mmcif-gen make-mmcif xchem --help                                                                    
usage: mmcif-gen make-mmcif xchem [-h] [--sqlite SQLITE] [--data-csv DATA_CSV]

options:
  -h, --help           show this help message and exit
  --sqlite SQLITE      Path to the .sqlite file for each data set
  --data-csv DATA_CSV  Path to the .csv file for each data set
```

Example command after fetching facility json:

```
mmcif-gen make-mmcif xchem --sqlite mmcif_gen/test/data/soakDBDataFile.sqlite --data-csv mmcif_gen/test/data/metadata.csv
```

Or you can manually specifiy the operation json as follows:

```
mmcif-gen make-mmcif --json mmcif_gen/operations/xchem/xchem_operations.json xchem --sqlite mmcif_gen/test/data/soakDBDataFile.sqlite --data-csv mmcif_gen/test/data/metadata.csv
```

#### CRIMS

```bash
# Using metadata from the CRIMS microservice
mmcif-gen make-mmcif --json crims_metadata.json --output-folder ./out --id I_1234 crims --crims-json metadata-from-crims.json
```

### Working with Investigation Files

Investigation files are a specialized type of mmCIF file that capture metadata across multiple experiments.

Investigation files are created in a very similar way:

#### PDBe

```bash
# Using model folder
mmcif-gen make-mmcif --json pdbe_investigation.json --output-folder ./out --id I_1234 pdbe --model-folder ./models 

# Using PDB IDs
mmcif-gen make-mmcif --json mmcif_gen/operations/pdbe/pdbe_investigation.json --output-folder ./out --id I_321  pdbe --pdb-ids 6dmn 6dpp 6do8


# Using CSV input
mmcif-gen make-mmcif  --json pdbe_investigation.json --output-folder ./out pdbe --csv-file groups.csv 
```

#### MAX IV

```bash
# Using SQLite database
mmcif-gen make-mmcif maxiv --json maxiv_investigation.json --sqlite fragmax.sqlite --output-folder ./out --id I_1234
```

#### XChem

```bash
# Using SQLite database with additional information
mmcif-gen make-mmcif xchem --json xchem_investigation.json --sqlite soakdb.sqlite --txt ./metadata --deposit ./deposit --output-folder ./out
```

### Regenerating the fragment-screening pilot repository

The public pilot Investigation files live at:

https://ftp.ebi.ac.uk/pub/databases/msd/fragment_screening/investigations/

Those files were originally built from related PDB group depositions. There is no separate pilot-only binary: regenerate them with the **PDBe** Investigation route and the current `pdbe_investigation.json` mapping (which writes `pdbx_ligscreen_*` categories).

**Preferred bulk route — CSV of groups**

1. Prepare a CSV with headers `GROUP_ID,ENTRY_ID` (one row per PDB entry in each Investigation / group).  
   - `GROUP_ID` becomes the Investigation identifier (for example `Frag_1002047`).  
   - `ENTRY_ID` is the PDB code for each member of that group.
2. Fetch or use the bundled PDBe operations file:

```bash
mmcif-gen fetch-facility-json pdbe_investigation -o ./mapping_operations
```

3. Generate all Investigations listed in the CSV (downloads member mmCIF models as needed):

```bash
mmcif-gen make-mmcif \
  --json ./mapping_operations/pdbe_investigation.json \
  --output-folder ./pilot_out \
  pdbe --csv-file groups.csv
```

**Single Investigation / smoke test**

```bash
mmcif-gen make-mmcif \
  --json mmcif_gen/operations/pdbe/pdbe_investigation.json \
  --output-folder ./pilot_out \
  --id Frag_1002047 \
  pdbe --pdb-ids 5qhy 5qi5 5qht
```

**After generation**

1. Validate each file against the current InvestigationCIF dictionary using [pdbe-mmcif-validator](https://github.com/PDBeurope/mmcif-validator) (generation and dictionary validation are separate steps — see below).  
2. Optionally enrich misses with `miss_importer` (see below) when structure-factor / ground-state sources are available.  
3. Replace the published FTP contents only after validation (and any local QA) succeeds.

### Validating Investigation files with mmcif-validator

[`pdbe-mmcif-validator`](https://github.com/PDBeurope/mmcif-validator) checks a `.cif` file against any CIF dictionary (local file or URL). For Investigation files, point it at the **InvestigationCIF** dictionary from [PDBeurope/InvestigationCIF](https://github.com/PDBeurope/InvestigationCIF), not only the core PDBx/mmCIF dictionary.

**Install**

```bash
pip install pdbe-mmcif-validator
```

After install, the CLI entry point is `validate-mmcif` (if it is not on your `PATH`, run the module script from a clone: `python path/to/mmcif-validator/vscode-extension/python-script/validate_mmcif.py`).

**Get the InvestigationCIF dictionary**

Clone or download from InvestigationCIF `dist/`:

| File | Use |
|------|-----|
| [`dist/mmcif_investigation.dic`](https://github.com/PDBeurope/InvestigationCIF/blob/main/dist/mmcif_investigation.dic) | Investigation extension (general Investigation + `ligscreen` categories). **Usual choice** for validating Investigation files. |
| [`dist/mmcif_investigation_inc_pdbx.dic`](https://github.com/PDBeurope/InvestigationCIF/blob/main/dist/mmcif_investigation_inc_pdbx.dic) | Combined PDBx/mmCIF + InvestigationCIF (large). Prefer when you also need full PDBx item checks in the same run. |

Raw download example:

```bash
curl -fsSL -o mmcif_investigation.dic \
  https://raw.githubusercontent.com/PDBeurope/InvestigationCIF/main/dist/mmcif_investigation.dic
```

**Validate one file**

```bash
# Recommended: local InvestigationCIF dictionary
validate-mmcif --file mmcif_investigation.dic ./pilot_out/Frag_1002047.cif

# Equivalent forms
validate-mmcif -f mmcif_investigation.dic ./pilot_out/Frag_1002047.cif
validate-mmcif mmcif_investigation.dic ./pilot_out/Frag_1002047.cif

# From a clone of mmcif-validator (if validate-mmcif is not on PATH)
python vscode-extension/python-script/validate_mmcif.py \
  --file /path/to/InvestigationCIF/dist/mmcif_investigation.dic \
  ./pilot_out/Frag_1002047.cif
```

**Batch-validate a regenerated pilot folder** (bash / Git Bash / WSL):

```bash
dic=mmcif_investigation.dic
fail=0
for f in ./pilot_out/*.cif; do
  echo "=== $f ==="
  validate-mmcif --file "$dic" "$f" || fail=1
done
exit $fail
```

PowerShell:

```powershell
$dic = "mmcif_investigation.dic"
$fail = 0
Get-ChildItem .\pilot_out\*.cif | ForEach-Object {
  Write-Host "=== $($_.Name) ==="
  python path\to\mmcif-validator\vscode-extension\python-script\validate_mmcif.py --file $dic $_.FullName
  if ($LASTEXITCODE -ne 0) { $fail = 1 }
}
exit $fail
```

## Data Enrichment

For investigation files that need enrichment with additional data (e.g., ground state information):

```bash
# Using the miss_importer utility (expects current ligscreen category names)
python mmcif_gen/util/miss_importer.py --investigation-file inv.cif --sf-file structure.sf
# or download SF by PDB id:
python mmcif_gen/util/miss_importer.py --investigation-file inv.cif --pdb-id 1ABC
```

## Operation JSON Files

The tool uses JSON configuration files to define how data should be transformed into mmCIF format. These files can be:

1. Fetched files using the `fetch-facility-json` command
2. Modified versions of official configurations

### Configuration File Structure

```json
    {
        "source_category" : "_audit_author",
        "source_items" : ["name"],
        "target_category" : "_audit_author",
        "target_items" : "_same",
        "operation" : "distinct_union",
        "operation_parameters" :{
            "primary_parameters" : ["name"]
        }
    }
```

Refer to existing JSON files in the `operations/` directory for examples.

## Development

### Project Structure

```
mmcif-gen/
├── facilities/            # Facility-specific implementations
│   ├── pdbe.py
│   ├── maxiv.py
│   └── ...
├── operations/           # JSON configuration files
│   ├── dls/
│   ├── maxiv/
│   └── ...
├── tests/               # Test cases
├── setup.py            # Package configuration
└── README.md          # Documentation
```

### Running Tests

```bash
python -m unittest discover -s tests
```

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request. For major changes, please open an issue first to discuss what you would like to change.

## Support

For issues and questions, please use the [GitHub issue tracker](https://github.com/PDBeurope/Investigations/issues).
