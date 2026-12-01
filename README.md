# Thoa CLI

Command-line interface for running bioinformatics workflows on the [Thoa](https://thoa.io) cloud platform.

Submit Snakemake and Nextflow pipelines, manage datasets, and monitor jobs — without managing infrastructure.

## Installation

```bash
pip install thoa
```

## Quick Start

Create your API key at [thoa.io/workbench/api_keys](https://thoa.io/workbench/api_keys), then:

```bash
export THOA_API_KEY="your_api_key"

thoa run \
  --cmd "bwa mem ref.fa reads.fq > aligned.sam" \
  --tools "bwa,samtools" \
  --n-cores 16 \
  --ram 64 \
  --input ./data \
  --output ./results
```

### Environments

Pick the job's software with at most one of these options:

- `--tools "bwa,samtools=1.9"`: conda packages from conda-forge and bioconda.
- `--env-source environment.yml` (or a pip `requirements.txt`, or `use-current` for your active conda/venv environment).
- `--env-id <id>`: reuse an environment from `thoa envs list`.
- `--image <ref>`: run in an existing public container image, as it is, e.g. `--image quay.io/biocontainers/samtools:1.19--h50ea8bc_0` or `--image ubuntu:22.04` (`docker://` references work too). Docker Hub, ghcr.io and quay.io are supported. The image is pinned to the digest its tag points at now, and its linux/amd64 version is used. Your command runs with the image's shell (bash if it has one) as root, so the image needs `/bin/sh`. AI fixes never change the image, only the command.

With none of them, the job runs in a base environment: the conda-forge and bioconda channels, no packages. Preflight then adds the packages your command needs, so `thoa run --cmd "samtools --version"` works without `--tools`. With `--disable-preflight`, nothing is added and the command runs in the bare environment.

### Public data

Pass public accessions straight to `--input`; THOA fetches them server-side, so nothing is downloaded to your machine:

```bash
thoa run -i SRR390728 --tools seqkit --cmd "seqkit stats *.fastq.gz"   # FASTQ for one run
thoa run -i PRJNA172563::reads/ ...                                     # every run of a project, into ./reads/
thoa run -i GCF_000001405.40 ...                                        # GRCh38 FASTA + GTF + GFF
```

- **Reads** (SRA/ENA/DDBJ): run, experiment, sample, study, BioProject or BioSample accessions (`SRR…`, `SRX…`, `SRS…`, `SAMN…`, `SRP…`, `PRJNA…`, `PRJEB…`), fetched as FASTQ.gz from ENA. A run lands in the current directory; other accessions land in `./<accession>/`.
- **Genomes**: NCBI assembly accessions (`GCF_…`, `GCA_…`; without a version you get the latest): `*_genomic.fna.gz`, `.gtf.gz`, `.gff.gz`.
- **GEO series** (`GSE…`): the series' raw reads as FASTQ into `./GSE…/fastq/`, once ENA has them. GEO's processed supplementary files aren't supported: GEO publishes no checksums for them.
- `::path` puts the files somewhere else. If a local file or directory has the same name as an accession, use `./NAME` for the local path or `sra:NAME` / `assembly:NAME` / `geo:NAME` for the accession.
- Your job starts staging each file as soon as it arrives, so it doesn't wait for the whole import. Large imports keep running if you close the terminal once your local files are uploaded: press Ctrl-C to detach, `thoa jobs attach <id>` to follow, `thoa jobs cancel <id>` to stop. Files already in your storage are not fetched again.

### Your datasets and files

Pass the id of a dataset or file you already have on THOA to `--input`. Nothing is uploaded again, and you can mix ids with local paths, Drive links and accessions:

```bash
thoa run -i <dataset-id> ...                    # the dataset's files, laid out under the current directory
thoa run -i <dataset-id>::inputs/ ...           # the same files directly under ./inputs/
thoa run -i <file-id>::refs/ -i ./reads ...     # one stored file into ./refs/, plus a local directory
thoa run -i <dataset-a> -i <dataset-b> ...      # both datasets combined into one input dataset
```

- A dataset without `::path` keeps the layout shown by `thoa dataset ls` (for example `data/a.fq` lands at `./data/a.fq`). With `::path`, the files go under `path`, without the dataset's top folder, the same way a local directory is placed.
- A file without `::path` lands in the current directory under its name. `::dir/` (or `::.`, `::..`) puts it inside that directory, and `::name` puts it at exactly `name`.
- If two inputs put different files at the same path, the run stops and lists the paths. The same file at the same path is staged once.
- `--input-dataset <id>` still works but is deprecated: use `--input <id>`.

## Commands

| Command | Description |
|---------|-------------|
| `thoa run` | Submit a remote job |
| `thoa dataset create` | Create a dataset from `--input` sources without running a job |
| `thoa dataset list` | List available datasets |
| `thoa dataset download` | Download a dataset |
| `thoa jobs list` | List recent jobs |
| `thoa tools` | Show available Bioconda/conda-forge packages |

## Documentation

- [Quickstart](https://thoa.io/docs/quickstart) — install and run your first job
- [CLI Guide](https://thoa.io/docs/cli) — full CLI reference
- [Cookbook](https://thoa.io/cookbook) — reproducible analysis recipes
- [Full Docs](https://thoa.io/docs) — platform overview and concepts
