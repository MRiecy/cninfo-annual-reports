#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
年度报告批量下载工具（巨潮资讯网）
==================================================
功能：自动爬取指定年份披露的上市公司年度报告（PDF）
作者：MRiecy
用途：课程实验作业 - 仅限学术研究使用
时间：2025年10月
版本：v1.4（支持巨潮资讯网可查询的所有年报）

说明：
- 本程序基于巨潮资讯网（www.cninfo.com.cn）公开API
- 下载内容为上市公司依法披露的年度报告
- 所有数据版权归原公司及巨潮资讯网所有
- 本代码仅用于学习与实验，禁止用于商业用途

防伪声明：
- 本程序为作者 MRiecy 原创作品
- 已嵌入Git信息机制（Git Commit ID + Git Author + Git Message）
- 未经授权不得冒用或声称拥有本代码著作权
"""

import requests
import os
import time
import re
import csv
from multiprocessing import Pool, Manager
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from git import Repo, InvalidGitRepositoryError


# --- 配置项 ---
# 配置开关：是否启用PDF下载
ENABLE_PDF_DOWNLOAD = False # 默认不下载，只生成CSV日志

# 输出文件夹
OUTPUT_DIR = "reports_2024_annual"

# 巨潮年报查询 API
API_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"

# 请求头（必须设置，否则可能被拒）
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36',
    'Referer': 'http://www.cninfo.com.cn/',
    'X-Requested-With': 'XMLHttpRequest',
    'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'
}

# 查询参数模板：2024年所有公司的年度报告
BASE_DATA_PARAMS = {
    'pageNum': 1,
    'pageSize': 30,  # 每页最多30条
    'column': 'szse',  # 可改为 'sse' 或留空，但实测 'szse' 能覆盖沪深
    'tabName': 'fulltext',
    'plate': '',
    'stock': '',  # 空表示所有公司
    'searchkey': '',
    'secid': '',
    'category': 'category_ndbg_szsh;',  # 年度报告分类
    'trade': '',
    'seDate': '2025-01-01~2025-12-28'  # 披露日期范围
}

# --- 辅助函数 ---
def sanitize_filename(filename):
    """清理文件名中的非法字符"""
    return re.sub(r'[<>:"/\\|?*\x00-\x1F]', '_', filename)

def fetch_announcements_page(page_num, data_params, session):
    current_data = data_params.copy()
    current_data['pageNum'] = page_num
    # 使用传入的session发送请求
    response = session.post(API_URL, data=current_data, timeout=10)
    response.raise_for_status() # 检查HTTP状态码，如果不是200则抛出异常
    response.encoding = 'utf-8'
    result = response.json()
    return result # 返回完整的JSON结果

def process_single_announcement(ann, report_data, filtered_report_data, output_dir, enable_download):
    title = ann.get('announcementTitle', '').replace('/', '_').replace('\\', '_')
    sec_code = ann.get('secCode', 'UNKNOWN')
    sec_name = ann.get('secName', 'UNKNOWN').replace('*', 'ST')
    adjunct_url = ann.get('adjunctUrl', '')
    announcement_time = ann.get('announcementTime', 0)  # 时间戳

    # 记录全部的年报信息
    report_data.append({
        '股票代码': sec_code,
        '股票名称': sec_name,
        '公告标题': title,
        '公告时间': time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(announcement_time / 1000)),
        'PDF链接': f"http://static.cninfo.com.cn/{adjunct_url}"
    })
    
    # 过滤掉标题中不包含“2024年年报”的年报
    if not ( "2024年年度报告" in title):
        return 0 # 不符合条件，不下载也不计数
    
    # 通过过滤器后，记录到过滤结果列表
    filtered_report_data.append({
        '股票代码': sec_code,
        '股票名称': sec_name,
        '公告标题': title,
        '公告时间': time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(announcement_time / 1000)),
        'PDF链接': f"http://static.cninfo.com.cn/{adjunct_url}"
    })

    if enable_download:
        pdf_url = f"http://static.cninfo.com.cn/{adjunct_url}"
        sanitized_title = sanitize_filename(title)
        filename = f"{sec_code}_{sec_name}_{sanitized_title}.pdf"
        filepath = os.path.join(output_dir, filename)
        
        if os.path.exists(filepath):
            print(f"已存在，跳过: {filename}")
        else:
            try:
                pdf_resp = requests.get(pdf_url, headers=HEADERS, timeout=20)
                if pdf_resp.status_code == 200:
                    with open(filepath, 'wb') as f:
                        f.write(pdf_resp.content)
                    download_count = 1
                    print(f"✅ 已下载: {filename}")
                else:
                    print(f"❌ 下载失败 (HTTP {pdf_resp.status_code}): {pdf_url}")
            except Exception as e:
                print(f"❌ 下载异常: {pdf_url} | 错误: {e}")
            
            time.sleep(0.8) # 控制请求频率
    return 1 # 统计通过过滤器的年报数量 (即使不下载)

# 定义一个工作进程函数，移到顶层以便可以被pickle
def worker_process(args):
    page_num, shared_report_data, shared_filtered_report_data, total_filtered_count_manager_value, output_dir, enable_download, api_url, headers, base_data_params = args

    # 为每个进程创建一个独立的Session
    session = requests.Session()
    session.headers.update(headers) # 更新Session的默认header

    # 配置重试策略
    retries = Retry(total=5, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
    session.mount('http://', HTTPAdapter(max_retries=retries))
    session.mount('https://', HTTPAdapter(max_retries=retries))

    page_filtered_count = 0
    try:
        print(f"进程 {os.getpid()} 正在处理页面 {page_num}...")
        # 获取页面数据
        api_response = fetch_announcements_page(page_num, base_data_params, session)
        announcements = api_response.get('announcements', [])
        
        # 增加延迟以避免频繁请求导致被封
        time.sleep(1 + page_num % 2) # 可以根据页码增加一些随机性
        
        if not announcements:
            print(f"页面 {page_num} 无更多数据。")
            return 0 # 返回0表示没有新的过滤数据
        else:
            print(f"页面 {page_num} 获取到 {len(announcements)} 条公告。")
        
        for ann in announcements:
            # process_single_announcement 会修改共享列表并返回是否通过过滤器
            result = process_single_announcement(ann, shared_report_data, shared_filtered_report_data, output_dir, enable_download)
            page_filtered_count += result
        
        return page_filtered_count

    except Exception as e:
        print(f"❌ 请求第 {page_num} 页失败: {e}")
        return 0 # 出现异常也返回0

def save_csv_files(output_dir, report_data, filtered_report_data):
    # 将全部年报信息保存到CSV文件（作为原始日志）
    all_reports_csv_filepath = os.path.join(output_dir, "所有年报原始日志.csv")
    if report_data:
        with open(all_reports_csv_filepath, 'w', newline='', encoding='utf-8-sig') as csvfile:
            fieldnames = ['股票代码', '股票名称', '公告标题', '公告时间', 'PDF链接']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

            writer.writeheader()
            for row in report_data:
                writer.writerow(row)
        print(f"✅ 所有年报原始日志已保存到: {all_reports_csv_filepath}")
    else:
        print("没有从API获取到任何年报信息可供保存为原始日志。")

    # 将过滤后的年报信息保存到CSV文件
    filtered_csv_filepath = os.path.join(output_dir, "2025年披露2024年年报_过滤结果.csv")
    if filtered_report_data:
        with open(filtered_csv_filepath, 'w', newline='', encoding='utf-8-sig') as csvfile:
            fieldnames = ['股票代码', '股票名称', '公告标题', '公告时间', 'PDF链接']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

            writer.writeheader()
            for row in filtered_report_data:
                writer.writerow(row)
        print(f"✅ 过滤后的年报信息已保存到: {filtered_csv_filepath}")
    else:
        print("没有符合条件的年报信息可供保存为过滤结果。")

def get_git_info():
    """打印 Git 防伪水印信息（一行调用，自动处理异常）"""
    try:
        repo = Repo(os.path.dirname(__file__), search_parent_directories=True)
        commit = repo.head.commit
        commit_id = commit.hexsha[:7]
        author = commit.author.name
        print("\n")
        print("=" * 50)
        print("📈 上市公司年度报告批量下载工具")
        print(f"👤 作者: {author}")
        print(f"🔖 Git 提交: {commit_id}")
        print("🎓 课程实验作业 - 仅限学术研究")
        print("📄 本程序基于 MRiecy 的原创实验代码")
        print("=" * 50)
        print(f"✅ 可通过以下命令验证此版本：\n   git show {commit_id}\n")
    except (InvalidGitRepositoryError, ValueError, Exception):
        # 任何异常（包括未安装 gitpython）都降级处理
        print("\n")
        print("=" * 50)
        print("📈 上市公司年度报告批量下载工具")
        print("👤 作者: MRiecy")
        print("🔖 Git 提交: unknown")
        print("🎓 课程实验作业 - 仅限学术研究")
        print("📄 本程序基于 MRiecy 的原创实验代码")
        print("=" * 50)
        print("⚠️  警告：未检测到 Git 仓库，无法验证代码来源\n")

# --- 主程序逻辑 ---
def main():
    get_git_info()
        
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    with Manager() as manager:
        shared_report_data = manager.list() # 存储所有从API获取的年报信息
        shared_filtered_report_data = manager.list() # 存储通过过滤器的年报信息
        total_filtered_count = manager.Value('i', 0) # 使用Manager.Value来共享计数器

        print("开始下载2025年披露的2024年年报文件...")

        # --- 动态获取总页数 ---
        total_pages = 1 # 默认至少1页
        try:
            # 使用一个临时session来获取总页数
            temp_session = requests.Session()
            temp_session.headers.update(HEADERS)
            retries = Retry(total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
            temp_session.mount('http://', HTTPAdapter(max_retries=retries))
            temp_session.mount('https://', HTTPAdapter(max_retries=retries))

            initial_response = fetch_announcements_page(1, BASE_DATA_PARAMS, temp_session)
            total_records = initial_response.get('totalRecordNum', 0)
            if total_records > 0:
                total_pages = (total_records + BASE_DATA_PARAMS['pageSize'] - 1) // BASE_DATA_PARAMS['pageSize']
            print(f"总记录数: {total_records}, 预计总页数: {total_pages}")
        except Exception as e:
            print(f"❌ 无法获取总页数，将使用默认页数范围 (1-100)。错误: {e}")
            total_pages = 100 # 如果获取失败，使用默认值

        # 使用进程池
        num_processes = os.cpu_count() or 4 # 至少4个进程
        print(f"启动 {num_processes} 个进程进行爬取...")

        # total_pages = 10   # 测试用，实际使用时注释掉

        pages_to_process_args = []
        # 动态生成要处理的页码范围
        for page_num in range(1, total_pages + 1):
            pages_to_process_args.append((page_num, shared_report_data, shared_filtered_report_data, total_filtered_count, OUTPUT_DIR, ENABLE_PDF_DOWNLOAD, API_URL, HEADERS, BASE_DATA_PARAMS))

        with Pool(processes=num_processes) as pool:
            results = pool.map(worker_process, pages_to_process_args)
            
            # 累加所有进程返回的过滤后的公告数量
            total_filtered_count.set(sum(results))
        
        print(f"\n🎉 任务完成！共找到 {total_filtered_count.get()} 份符合条件的年报。")
        print(f"文件保存在文件夹: '{OUTPUT_DIR}'")

        save_csv_files(OUTPUT_DIR, shared_report_data, shared_filtered_report_data)

if __name__ == "__main__":
    main()      