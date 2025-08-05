import os
import sys
import requests
from zipfile import ZipFile

def download_zip_file(url, output_dir):
    response = requests.get(url, stream=True)
    os.makedirs(output_dir, exist_ok=True)
    if response.status_code == 200:
        filename = os.path.join(output_dir, "archive.zip")
        with open(filename, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        print(f"Downloaded zip file: {filename}")
        return filename
    else:
        raise Exception(f"Failed to download file. Status code: {response.status_code}")

def extract_zip_file(zip_filename, output_dir):
    with ZipFile(zip_filename, "r") as zip_file:
        zip_file.extractall(output_dir)
    print(f"Extracted files written to: {output_dir}")
    print("Removing the zip file")
    os.remove(zip_filename)

def fix_json_dict(output_dir):
    import json
    file_path = os.path.join(output_dir, "dict_artists.json")
    with open(file_path, "r") as f:
        data = json.load(f)
    with open(os.path.join(output_dir, "fixed_da.json"), "w", encoding="utf-8") as f_out:
        for key, values in data.items():
            record = {"id": key, "related_ids": values}
            json.dump(record, f_out, ensure_ascii=False)
            f_out.write("\n")
        print(f"File {file_path} has been fixed and written to {output_dir} as fixed_da.json")
    print("Removing the original file")
    os.remove(file_path)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Extraction path is required")
        print("Example usage:")
        print("python extract/execute.py /path/to/output")
    else:
        try:
            print("Starting extraction engine...")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/1993933/3294812/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250803%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250803T145034Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=b058d4250cc712c50f8651fe20e9c48f3047bc036defcd553707947d9236000b32f80a0ddd8c43b47a2115586e23966bd3c822259cf0246aa84bdfea090048a16e9c8aa66ad97b3b14eda840702712a180e94b7faf8e65ac1ecb8286a3a0e418c1db07e9ee18bb3eae5933676f701fa0064210aa2ace222a31717d368d805cf20a21953ea83391b709f7c9a86efa392ef971949d0b9f2b15868cff52b9daecd1396ef9a3e0dbe82be8146de093c3f676f144b84a02a5984e1474d2a4910f4244167132a1c6871c3f73a8f7c01b974698c6adecdcac3db1b8deb677ba61572a19cf963a6f05913a4f56b92be621101349a54b587c884282060a32ef943ebb6702"
            zip_filename = download_zip_file(KAGGLE_URL, EXTRACT_PATH)
            extract_zip_file(zip_filename, EXTRACT_PATH)
            fix_json_dict(EXTRACT_PATH)
            print("Extraction completed!")
        except Exception as e:
            print(f"Error: {e}")
