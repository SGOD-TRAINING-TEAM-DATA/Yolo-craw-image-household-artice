import os
import json
import argparse
import shutil

def backup_metadata(metadata_path):
    """Tạo backup cho file metadata"""
    backup_path = metadata_path + '.backup'
    if not os.path.exists(backup_path):
        shutil.copy2(metadata_path, backup_path)
        print(f"Đã tạo backup: {backup_path}")

def process_metadata_file(metadata_path):
    """Xử lý một file metadata.json"""
    print(f"\nĐang xử lý: {metadata_path}")
    
    # Tạo backup
    backup_metadata(metadata_path)
    
    # Đọc metadata
    try:
        with open(metadata_path, 'r', encoding='utf-8') as f:
            metadata = json.load(f)
    except Exception as e:
        print(f"Lỗi khi đọc file: {str(e)}")
        return
    
    if not isinstance(metadata, list):
        print("Metadata không phải là danh sách, bỏ qua")
        return
    
    # Lấy thư mục chứa metadata.json
    folder_path = os.path.dirname(metadata_path)
    
    # Lấy danh sách file ảnh trong thư mục
    image_files = set()
    for file in os.listdir(folder_path):
        if file.lower().endswith(('.png', '.jpg', '.jpeg', '.webp')):
            image_files.add(file)
    
    print(f"Tìm thấy {len(image_files)} file ảnh trong thư mục")
    
    # Lọc metadata
    cleaned_metadata = []
    removed_count = 0
    
    for item in metadata:
        if not isinstance(item, dict):
            continue
            
        # Lấy local_path từ metadata
        local_path = item.get('local_path', '')
        if not local_path:
            cleaned_metadata.append(item)
            continue
        
        # Trích xuất tên file từ local_path
        filename = os.path.basename(local_path)
        
        # Kiểm tra xem file có tồn tại không
        if filename in image_files:
            cleaned_metadata.append(item)
        else:
            print(f"  - Xóa entry: {filename} (không tồn tại)")
            removed_count += 1
    
    # Lưu metadata đã làm sạch
    if removed_count > 0:
        try:
            with open(metadata_path, 'w', encoding='utf-8') as f:
                json.dump(cleaned_metadata, f, ensure_ascii=False, indent=2)
            print(f"Đã xóa {removed_count} entry, còn lại {len(cleaned_metadata)} entry")
        except Exception as e:
            print(f"Lỗi khi lưu file: {str(e)}")
    else:
        print("Không có entry nào cần xóa")

def find_and_process_metadata(root_folder):
    """Tìm và xử lý tất cả file metadata.json"""
    metadata_files = []
    
    for root, dirs, files in os.walk(root_folder):
        for file in files:
            if file.lower() == 'metadata.json':
                metadata_files.append(os.path.join(root, file))
    
    print(f"Tìm thấy {len(metadata_files)} file metadata.json")
    
    for metadata_path in metadata_files:
        process_metadata_file(metadata_path)

def main():
    parser = argparse.ArgumentParser(description='Xử lý metadata.json - kiểm tra và xóa entry không có ảnh')
    parser.add_argument('root_folder', help='Thư mục gốc chứa các thư mục với metadata.json')
    
    args = parser.parse_args()
    
    if not os.path.exists(args.root_folder):
        print("Thư mục gốc không tồn tại!")
        return
    
    find_and_process_metadata(args.root_folder)
    print("\nHoàn thành!")

if __name__ == "__main__":
    main()