"""Generate a small Colab notebook that runs the project CLI without Spark ETL."""

import json
import uuid
from pathlib import Path


DESTINATION = Path(__file__).with_name("Run_Full_Pipeline_Colab.ipynb")


def markdown(source: str) -> dict[str, object]:
    return {
        "cell_type": "markdown",
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": source.splitlines(keepends=True),
    }


def code(source: str) -> dict[str, object]:
    return {
        "cell_type": "code",
        "execution_count": None,
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "outputs": [],
        "source": source.splitlines(keepends=True),
    }


def main() -> None:
    cells = [
        markdown(
            "# Chạy pipeline NYC TLC trên Colab\n\n"
            "Notebook này chạy CLI Python trên các CSV đầu vào thật. Nó không khởi tạo Spark "
            "và không chạy lại ETL 129 tháng. Đầu ra được lưu trong Google Drive.\n\n"
            "Cần có tệp `nyc_tlc_pipeline_bundle.zip` do nhóm tạo từ thư mục dự án. "
            "Lần đầu chạy, Colab sẽ hỏi bạn tải ZIP lên nếu tệp chưa có trên Drive."
        ),
        code(
            "from pathlib import Path\n"
            "from google.colab import drive, files\n"
            "import shutil, sys, zipfile\n\n"
            "drive.mount('/content/drive')\n"
            "DRIVE_ROOT = Path('/content/drive/MyDrive')\n"
            "PROJECT_ROOT = DRIVE_ROOT / 'NYC_TLC_Full_Pipeline'\n"
            "BUNDLE_PATH = DRIVE_ROOT / 'nyc_tlc_pipeline_bundle.zip'\n"
            "PROJECT_ROOT.mkdir(parents=True, exist_ok=True)\n"
            "print('Project folder:', PROJECT_ROOT)"
        ),
        code(
            "required = [PROJECT_ROOT / 'run_full_pipeline.py', PROJECT_ROOT / 'pipeline' / 'runner.py', "
            "PROJECT_ROOT / 'artifacts' / 'df_master_backtest_source.csv']\n"
            "if not all(path.is_file() for path in required):\n"
            "    if not BUNDLE_PATH.is_file():\n"
            "        print('Chọn nyc_tlc_pipeline_bundle.zip để tải lên Drive.')\n"
            "        uploaded = files.upload()\n"
            "        zip_names = [name for name in uploaded if name.lower().endswith('.zip')]\n"
            "        if not zip_names:\n"
            "            raise FileNotFoundError('Cần tải lên một tệp .zip của pipeline.')\n"
            "        shutil.copy2(Path(zip_names[0]), BUNDLE_PATH)\n"
            "    with zipfile.ZipFile(BUNDLE_PATH) as archive:\n"
            "        root = PROJECT_ROOT.resolve()\n"
            "        for member in archive.infolist():\n"
            "            target = (PROJECT_ROOT / member.filename).resolve()\n"
            "            if target != root and root not in target.parents:\n"
            "                raise ValueError(f'Đường dẫn không hợp lệ trong ZIP: {member.filename}')\n"
            "        archive.extractall(PROJECT_ROOT)\n"
            "missing = [str(path.relative_to(PROJECT_ROOT)) for path in required if not path.is_file()]\n"
            "if missing:\n"
            "    raise FileNotFoundError('Thiếu tệp trong bundle: ' + ', '.join(missing))\n"
            "DRIVE_MANIFEST = DRIVE_ROOT / 'checkpoints_taxi' / 'ingestion_manifest.csv'\n"
            "if DRIVE_MANIFEST.is_file():\n"
            "    (PROJECT_ROOT / 'artifacts').mkdir(parents=True, exist_ok=True)\n"
            "    shutil.copy2(DRIVE_MANIFEST, PROJECT_ROOT / 'artifacts' / 'ingestion_manifest.csv')\n"
            "    print('Đã dùng ingestion manifest đang có trên Drive.')\n"
            "print('Đã chuẩn bị mã và CSV trong Drive.')"
        ),
        markdown(
            "## Chạy CLI\n\n"
            "Lệnh dưới đây kiểm tra dữ liệu, dựng các lớp Bronze/Silver/Gold, hàng đợi rà soát "
            "và dashboard. Nó không tải raw Parquet và không chạy mô hình lại."
        ),
        code(
            "import subprocess\n"
            "command = [sys.executable, str(PROJECT_ROOT / 'run_full_pipeline.py'), '--root', str(PROJECT_ROOT)]\n"
            "subprocess.run(command, cwd=PROJECT_ROOT, check=True)\n"
            "DASHBOARD_PATH = PROJECT_ROOT / 'dashboard' / 'index.html'\n"
            "print('Dashboard đã lưu tại:', DASHBOARD_PATH)\n"
            "# Tùy chọn tải dashboard HTML về máy để mở offline:\n"
            "# files.download(str(DASHBOARD_PATH))"
        ),
        markdown(
            "## Đầu ra\n\n"
            "- `data/bronze/source_manifest.csv`\n"
            "- `data/silver/monthly_master.csv`\n"
            "- `data/gold/analytics/`, `data/gold/models/`, `data/gold/decision/`\n"
            "- `data/pipeline_run_summary.json`\n"
            "- `dashboard/index.html`\n\n"
            "Raw Parquet không được chép vào bundle hoặc thư mục kết quả."
        ),
    ]
    notebook = {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    DESTINATION.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"Wrote {DESTINATION} with {len(cells)} cells.")


if __name__ == "__main__":
    main()
