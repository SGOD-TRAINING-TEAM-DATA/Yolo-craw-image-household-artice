import os
import io
import json
import hashlib
import time
import random
from datetime import datetime
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload
from googleapiclient.discovery import build
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from google.auth.transport.requests import Request

# ==================== CẤU HÌNH ====================
SCOPES = ['https://www.googleapis.com/auth/drive']
UPLOAD_STATE_FILE = 'drive_upload_state.json'

# ==================== CẤU HÌNH ĐƯỜNG DẪN DRIVE ====================
DRIVE_CLASS_FOLDER_ID = '1BbAPHplZ8Sqj70R2Xvu0tURNyI2KAeFj'

# ==================== CẤU HÌNH KIỂM TRA ====================
# Sẽ được thiết lập trong main()
CHECK_EXISTING_ON_DRIVE = True  # Giá trị mặc định

# ==================== QUẢN LÝ TRẠNG THÁI UPLOAD ====================
class UploadStateManager:
    def __init__(self):
        self.state_file = UPLOAD_STATE_FILE
        self.upload_state = self.load_upload_state()
    
    def load_upload_state(self):
        """Load trạng thái upload từ file"""
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, 'r', encoding='utf-8') as f:
                    return json.load(f)
            except:
                pass
        return {
            "last_upload_time": None,
            "uploaded_files": {},
            "drive_folder_id": DRIVE_CLASS_FOLDER_ID,
            "category_folders": {},
            "verified_files": {}
        }
    
    def save_upload_state(self):
        """Lưu trạng thái upload"""
        try:
            with open(self.state_file, 'w', encoding='utf-8') as f:
                json.dump(self.upload_state, f, ensure_ascii=False, indent=2)
        except Exception as e:
            print(f"❌ Lỗi lưu trạng thái: {e}")
    
    def calculate_file_hash(self, file_path):
        """Tính hash MD5 của file"""
        try:
            hasher = hashlib.md5()
            with open(file_path, 'rb') as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hasher.update(chunk)
            return hasher.hexdigest()
        except Exception as e:
            print(f"❌ Lỗi tính hash file {file_path}: {e}")
            return None
    
    def is_file_uploaded(self, file_path, category):
        """Kiểm tra xem file đã được upload chưa (cache local)"""
        file_hash = self.calculate_file_hash(file_path)
        if not file_hash:
            return False
        
        file_key = f"{category}_{os.path.basename(file_path)}_{file_hash}"
        
        if file_key in self.upload_state["uploaded_files"]:
            return True
            
        if file_key in self.upload_state.get("verified_files", {}):
            return True
            
        return False
    
    def mark_file_uploaded(self, file_path, file_id, category):
        """Đánh dấu file đã upload"""
        file_hash = self.calculate_file_hash(file_path)
        if not file_hash:
            return
        
        file_key = f"{category}_{os.path.basename(file_path)}_{file_hash}"
        
        self.upload_state["uploaded_files"][file_key] = {
            "file_id": file_id,
            "file_path": file_path,
            "file_name": os.path.basename(file_path),
            "category": category,
            "upload_time": datetime.now().isoformat(),
            "file_hash": file_hash
        }
        self.save_upload_state()
    
    def mark_file_verified(self, file_path, category, file_id=None):
        """Đánh dấu file đã được xác minh tồn tại trên Drive"""
        file_hash = self.calculate_file_hash(file_path)
        if not file_hash:
            return
        
        file_key = f"{category}_{os.path.basename(file_path)}_{file_hash}"
        
        if "verified_files" not in self.upload_state:
            self.upload_state["verified_files"] = {}
            
        self.upload_state["verified_files"][file_key] = {
            "file_path": file_path,
            "file_name": os.path.basename(file_path),
            "category": category,
            "verified_time": datetime.now().isoformat(),
            "file_hash": file_hash
        }
        if file_id:
            self.upload_state["verified_files"][file_key]["file_id"] = file_id
        
        self.save_upload_state()
    
    def get_new_files(self, directory_path, category):
        """Lấy danh sách file mới chưa được upload"""
        new_files = []
        if not os.path.exists(directory_path):
            return new_files
            
        for root, dirs, files in os.walk(directory_path):
            for file in files:
                file_path = os.path.join(root, file)
                if not self.is_file_uploaded(file_path, category):
                    new_files.append(file_path)
        return new_files

# ==================== GOOGLE DRIVE SERVICE ====================
def authenticate_drive():
    """Xác thực với Google Drive API - CHỈ SỬ DỤNG OAuth 2.0"""
    try:
        creds = None
        
        if os.path.exists('token.json'):
            creds = Credentials.from_authorized_user_file('token.json', SCOPES)
        
        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                creds.refresh(Request())
            else:
                if not os.path.exists('credentials.json'):
                    print("❌ Không tìm thấy file credentials.json")
                    return None
                flow = InstalledAppFlow.from_client_secrets_file('credentials.json', SCOPES)
                creds = flow.run_local_server(port=0)
            
            with open('token.json', 'w') as token:
                token.write(creds.to_json())
        
        service = build('drive', 'v3', credentials=creds)
        print("✅ Google Drive authenticated using OAuth 2.0")
        return service
        
    except Exception as e:
        print(f"❌ OAuth 2.0 authentication failed: {e}")
        return None

def check_drive_connection(service):
    """Kiểm tra kết nối Google Drive"""
    try:
        service.files().list(pageSize=1).execute()
        print("✅ Google Drive connection: SUCCESS")
        return True
    except Exception as e:
        print(f"❌ Google Drive connection: FAILED - {e}")
        return False

def verify_folder_access(service, folder_id):
    """Kiểm tra quyền truy cập thư mục"""
    try:
        folder = service.files().get(fileId=folder_id, fields='id, name').execute()
        print(f"📁 Drive folder: {folder.get('name')} (ID: {folder_id})")
        return True
    except Exception as e:
        print(f"❌ Cannot access folder {folder_id}: {e}")
        return False

def check_file_exists_on_drive(service, file_path, category, category_folder_id):
    """KIỂM TRA THỰC TẾ FILE ĐÃ CÓ TRÊN DRIVE CHƯA"""
    try:
        filename = os.path.basename(file_path)
        
        query = f"name = '{filename}' and '{category_folder_id}' in parents and trashed=false"
        results = service.files().list(
            q=query,
            fields='files(id, name, size)',
            pageSize=1
        ).execute()
        
        files = results.get('files', [])
        if files:
            print(f"   ✅ Đã tồn tại trên Drive: {filename}")
            return files[0]['id']
        
        return None
    except Exception as e:
        print(f"   ⚠️  Lỗi kiểm tra file trên Drive: {e}")
        return None

# ==================== QUẢN LÝ THƯ MỤC DRIVE ====================
def find_category_folder(service, parent_id, category_name):
    """Tìm thư mục category trong thư mục cha"""
    try:
        query = f"name = '{category_name}' and mimeType='application/vnd.google-apps.folder' and '{parent_id}' in parents and trashed=false"
        results = service.files().list(q=query, fields='files(id, name)').execute()
        folders = results.get('files', [])
        
        if folders:
            print(f"   📂 Found category: {category_name} (ID: {folders[0]['id']})")
            return folders[0]['id']
        
        print(f"   ❌ Category folder not found: {category_name}")
        return None
    except Exception as e:
        print(f"❌ Lỗi tìm thư mục category {category_name}: {e}")
        return None

def create_category_folder(service, parent_id, category_name):
    """Tạo thư mục category mới"""
    try:
        folder_metadata = {
            'name': category_name,
            'mimeType': 'application/vnd.google-apps.folder',
            'parents': [parent_id]
        }
        
        folder = service.files().create(body=folder_metadata, fields='id').execute()
        print(f"   📂 Created category: {category_name} (ID: {folder['id']})")
        return folder['id']
        
    except Exception as e:
        print(f"❌ Error creating category folder {category_name}: {e}")
        return None

def get_or_create_category_folder(service, parent_id, category_name):
    """Tạo hoặc lấy thư mục category từ Google Drive"""
    existing_folder = find_category_folder(service, parent_id, category_name)
    if existing_folder:
        return existing_folder
    return create_category_folder(service, parent_id, category_name)

# ==================== UPLOAD THÔNG MINH ====================
def upload_file_to_drive(service, upload_state, file_path, category, folder_id, check_existing=True):
    """Upload file lên Google Drive với kiểm tra thông minh"""
    try:
        if not os.path.exists(file_path):
            print(f"❌ File not found: {file_path}")
            return None
        
        filename = os.path.basename(file_path)
        
        # KIỂM TRA CACHE LOCAL TRƯỚC
        if upload_state.is_file_uploaded(file_path, category):
            print(f"   ⏭️  Đã upload (cache): {filename}")
            return "already_uploaded"
        
        # KIỂM TRA TRÊN DRIVE NẾU ĐƯỢC BẬT
        if check_existing:
            existing_file_id = check_file_exists_on_drive(service, file_path, category, folder_id)
            if existing_file_id:
                upload_state.mark_file_verified(file_path, category, existing_file_id)
                return "already_on_drive"
        
        # NẾU CHƯA CÓ, THỰC HIỆN UPLOAD
        MAX_RETRIES = 3
        RETRY_DELAY = 2
        
        for attempt in range(MAX_RETRIES):
            try:
                file_metadata = {
                    'name': filename,
                    'parents': [folder_id]
                }
                
                file_extension = os.path.splitext(file_path)[1].lower()
                mime_type = 'application/octet-stream'
                
                if file_extension in ['.jpg', '.jpeg']:
                    mime_type = 'image/jpeg'
                elif file_extension == '.png':
                    mime_type = 'image/png'
                elif file_extension == '.json':
                    mime_type = 'application/json'
                elif file_extension == '.txt':
                    mime_type = 'text/plain'
                
                media = MediaFileUpload(file_path, mimetype=mime_type, resumable=True)
                file = service.files().create(
                    body=file_metadata,
                    media_body=media,
                    fields='id, name'
                ).execute()
                
                upload_state.mark_file_uploaded(file_path, file.get('id'), category)
                print(f"   ✅ Uploaded: {filename}")
                return file.get('id')
                
            except Exception as e:
                if attempt < MAX_RETRIES - 1:
                    print(f"   ⚠️  Lỗi upload (lần {attempt + 1}), thử lại sau {RETRY_DELAY}s...")
                    time.sleep(RETRY_DELAY)
                else:
                    print(f"   ❌ Upload thất bại sau {MAX_RETRIES} lần: {filename}")
                    raise e
                    
        return None
        
    except Exception as e:
        print(f"❌ Error uploading file {file_path}: {e}")
        return None

def sync_category_to_drive(service, upload_state, category_path, category_name, parent_folder_id, check_existing=True):
    """Đồng bộ một category từ local lên Drive"""
    try:
        if not os.path.exists(category_path):
            print(f"❌ Category path not found: {category_path}")
            return 0
        
        category_folder_id = get_or_create_category_folder(service, parent_folder_id, category_name)
        if not category_folder_id:
            return 0
        
        new_files = upload_state.get_new_files(category_path, category_name)
        
        if not new_files:
            print(f"   📭 Không có file mới: {category_name}")
            return 0
        
        print(f"   🔄 Tìm thấy {len(new_files)} file cần kiểm tra")
        
        uploaded_count = 0
        skipped_count = 0
        
        for i, file_path in enumerate(new_files):
            print(f"   📋 Đang xử lý {i+1}/{len(new_files)}: {os.path.basename(file_path)}")
            
            result = upload_file_to_drive(service, upload_state, file_path, category_name, category_folder_id, check_existing)
            
            if result == "already_uploaded" or result == "already_on_drive":
                skipped_count += 1
            elif result:
                uploaded_count += 1
            
            # Thêm delay nhỏ để tránh rate limit
            if i < len(new_files) - 1:
                time.sleep(0.5)
        
        print(f"   📊 Kết quả: {uploaded_count} uploaded, {skipped_count} skipped")
        return uploaded_count
        
    except Exception as e:
        print(f"❌ Error syncing category {category_name}: {e}")
        return 0

# ==================== HÀM CHÍNH ĐỂ UPDATE DRIVE ====================
def update_drive_data(check_existing=True):
    """Hàm chính để update dữ liệu lên Drive"""
    print("🚀 Bắt đầu đồng bộ Drive...")
    print(f"🔍 Chế độ kiểm tra: {'BẬT' if check_existing else 'TẮT'}")
    
    if DRIVE_CLASS_FOLDER_ID == 'PASTE_YOUR_CLASS_DO_GIA_DUNG_FOLDER_ID_HERE':
        print("❌ CHƯA CẤU HÌNH DRIVE FOLDER ID!")
        return False
    
    service = authenticate_drive()
    if not service:
        return False
    
    if not check_drive_connection(service):
        return False
    
    if not verify_folder_access(service, DRIVE_CLASS_FOLDER_ID):
        return False
    
    upload_state = UploadStateManager()
    
    # Hiển thị thống kê cache
    total_cached = len(upload_state.upload_state.get("uploaded_files", {}))
    total_verified = len(upload_state.upload_state.get("verified_files", {}))
    print(f"📊 Cache: {total_cached} file đã upload, {total_verified} file đã xác minh")
    
    base_data_dir = "DATA/object_detection"
    
    if not os.path.exists(base_data_dir):
        print(f"❌ Data directory not found: {base_data_dir}")
        return False
    
    categories = ['toaster', 'table', 'sofa', 'shelf', 'scissors', 'dishwasher','bed','cabinet']
    total_uploaded = 0
    total_skipped = 0
    
    print(f"\n📁 Đang xử lý {len(categories)} categories...")
    
    for category in categories:
        category_path = os.path.join(base_data_dir, category)
        if os.path.exists(category_path):
            print(f"\n{'='*60}")
            print(f"🔄 Đang xử lý: {category}")
            print(f"{'='*60}")
            
            # Đếm số file trong thư mục local
            local_files = []
            for root, dirs, files in os.walk(category_path):
                for file in files:
                    local_files.append(os.path.join(root, file))
            
            print(f"   📁 Local: {len(local_files)} file")
            
            uploaded_count = sync_category_to_drive(service, upload_state, category_path, category, DRIVE_CLASS_FOLDER_ID, check_existing)
            total_uploaded += uploaded_count
            
            # Tính số file đã bỏ qua
            new_files = upload_state.get_new_files(category_path, category)
            skipped_count = len(local_files) - len(new_files) - uploaded_count
            total_skipped += skipped_count
            
        else:
            print(f"\n⚠️  Category not found locally: {category}")
    
    print(f"\n🎉 HOÀN THÀNH ĐỒNG BỘ!")
    print(f"📊 TỔNG KẾT:")
    print(f"   • File mới upload: {total_uploaded}")
    print(f"   • File đã có (bỏ qua): {total_skipped}")
    print(f"   • Kiểm tra Drive: {'CÓ' if check_existing else 'KHÔNG'}")
    
    return True

# ==================== HÀM QUẢN LÝ ====================
def show_upload_status():
    """Hiển thị trạng thái upload hiện tại"""
    upload_state = UploadStateManager()
    state = upload_state.upload_state
    
    print("📊 TRẠNG THÁI UPLOAD:")
    print(f"   • Lần upload cuối: {state.get('last_upload_time', 'Never')}")
    print(f"   • File đã upload: {len(state.get('uploaded_files', {}))}")
    print(f"   • File đã xác minh: {len(state.get('verified_files', {}))}")
    print(f"   • Drive folder ID: {DRIVE_CLASS_FOLDER_ID}")
    
    categories = {}
    for file_key, file_info in state.get('uploaded_files', {}).items():
        category = file_info.get('category', 'unknown')
        categories[category] = categories.get(category, 0) + 1
    
    if categories:
        print(f"   • File theo category:")
        for category, count in sorted(categories.items()):
            print(f"      - {category}: {count} files")

def clear_upload_state():
    """Xóa cache upload (sẽ kiểm tra lại tất cả)"""
    upload_state = UploadStateManager()
    upload_state.upload_state = {
        "last_upload_time": None,
        "uploaded_files": {},
        "drive_folder_id": DRIVE_CLASS_FOLDER_ID,
        "category_folders": {},
        "verified_files": {}
    }
    upload_state.save_upload_state()
    print("🗑️  Đã xóa cache. Lần chạy sau sẽ kiểm tra lại tất cả file.")

# ==================== MAIN EXECUTION ====================
if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1:
        command = sys.argv[1]
        if command == "status":
            show_upload_status()
        elif command == "clear":
            clear_upload_state()
        elif command == "fast":
            print("🚀 Chế độ NHANH - chỉ kiểm tra cache local")
            update_drive_data(check_existing=False)
        elif command == "safe":
            print("🔒 Chế độ AN TOÀN - kiểm tra cả Drive")
            update_drive_data(check_existing=True)
        else:
            print("Usage:")
            print("  python drive_uploader.py          # Update (mặc định kiểm tra Drive)")
            print("  python drive_uploader.py fast     # Chế độ nhanh (chỉ cache local)")
            print("  python drive_uploader.py safe     # Chế độ an toàn (kiểm tra Drive)")
            print("  python drive_uploader.py status   # Xem trạng thái")
            print("  python drive_uploader.py clear    # Xóa cache")
    else:
        # Mặc định: kiểm tra cả Drive
        update_drive_data(check_existing=True)