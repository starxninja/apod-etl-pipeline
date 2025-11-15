"""
APOD ETL Pipeline DAG
This DAG orchestrates the complete ETL pipeline for NASA APOD data
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import os
import sys
import logging

# Add scripts directory to path
sys.path.insert(0, '/opt/airflow/scripts')

from etl_operations import extract_apod_data, transform_apod_data, load_to_postgres, load_to_csv

logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'apod_etl_pipeline',
    default_args=default_args,
    description='ETL Pipeline for NASA APOD Data with DVC and Git',
    schedule_interval=timedelta(days=1),  # Run daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'nasa', 'apod', 'dvc', 'postgres'],
)


def extract_task(**context):
    """Step 1: Extract data from NASA APOD API"""
    api_key = os.getenv('NASA_API_KEY', 'DEMO_KEY')
    raw_data = extract_apod_data(api_key)
    
    # Store in XCom for next task
    context['ti'].xcom_push(key='raw_data', value=raw_data)
    return raw_data


def transform_task(**context):
    """Step 2: Transform raw data"""
    # Get data from previous task
    ti = context['ti']
    raw_data = ti.xcom_pull(key='raw_data', task_ids='extract_data')
    
    # Transform data
    df = transform_apod_data(raw_data)
    
    # Store DataFrame as dict in XCom (Airflow limitation)
    df_dict = df.to_dict('records')
    ti.xcom_push(key='transformed_data', value=df_dict)
    ti.xcom_push(key='df_columns', value=list(df.columns))
    
    return df_dict


def load_task(**context):
    """Step 3: Load data to PostgreSQL and CSV"""
    # Get data from previous task
    ti = context['ti']
    df_dict = ti.xcom_pull(key='transformed_data', task_ids='transform_data')
    df_columns = ti.xcom_pull(key='df_columns', task_ids='transform_data')
    
    # Reconstruct DataFrame
    import pandas as pd
    if df_dict and len(df_dict) > 0:
        df = pd.DataFrame(df_dict)
        # Ensure columns are in correct order
        if df_columns:
            df = df[df_columns]
    else:
        logger.error("No data received from transform task!")
        raise ValueError("Empty DataFrame received from transform task")
    
    logger.info(f"DataFrame shape before loading: {df.shape}")
    logger.info(f"DataFrame columns: {list(df.columns)}")
    logger.info(f"DataFrame first row: {df.iloc[0].to_dict() if len(df) > 0 else 'Empty'}")
    
    # Load to PostgreSQL
    load_to_postgres(
        df=df,
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=int(os.getenv('POSTGRES_PORT', 5432)),
        database=os.getenv('POSTGRES_DB', 'apod_db'),
        user=os.getenv('POSTGRES_USER', 'postgres'),
        password=os.getenv('POSTGRES_PASSWORD', 'postgres')
    )
    
    # Load to CSV
    csv_path = '/opt/airflow/data/apod_data.csv'
    load_to_csv(df, csv_path)
    
    return "Data loaded successfully"


def dvc_add_task(**context):
    """Step 4: Add CSV file to DVC version control"""
    import subprocess
    import stat
    
    csv_path = '/opt/airflow/data/apod_data.csv'
    dvc_file = '/opt/airflow/data/apod_data.csv.dvc'
    
    # Ensure data directory exists
    os.makedirs('/opt/airflow/data', exist_ok=True)
    
    # Check if CSV file exists
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"CSV file not found: {csv_path}")
    
    # Use a custom DVC cache location to avoid volume mount permission issues
    dvc_cache_dir = '/tmp/dvc_cache'
    dvc_tmp_dir = '/tmp/dvc_tmp'
    
    # Create DVC directories in /tmp (not mounted, so no permission issues)
    os.makedirs(dvc_cache_dir, exist_ok=True)
    os.makedirs(dvc_tmp_dir, exist_ok=True)
    
    # Set environment variables for DVC (DVC doesn't support cache_dir in config)
    env = os.environ.copy()
    env['DVC_CACHE_DIR'] = dvc_cache_dir
    env['TMPDIR'] = dvc_tmp_dir
    env['TMP'] = dvc_tmp_dir
    
    # Initialize Git first (required for DVC, even if we use --no-scm, DVC still checks for Git)
    if not os.path.exists('/opt/airflow/.git'):
        logger.info("Initializing Git repository...")
        result = subprocess.run(
            ['git', 'init'],
            cwd='/opt/airflow',
            capture_output=True,
            text=True,
            env=env
        )
        if result.returncode != 0:
            logger.warning(f"Git init warning: {result.stderr}")
        else:
            # Configure Git user (required for commits)
            subprocess.run(
                ['git', 'config', '--global', 'user.email', 'airflow@example.com'],
                cwd='/opt/airflow',
                capture_output=True
            )
            subprocess.run(
                ['git', 'config', '--global', 'user.name', 'Airflow'],
                cwd='/opt/airflow',
                capture_output=True
            )
            logger.info("Git repository initialized")
    
    # Check if DVC is initialized
    if not os.path.exists('/opt/airflow/.dvc'):
        logger.info("Initializing DVC...")
        # Initialize DVC without --no-scm since we have Git now
        result = subprocess.run(
            ['dvc', 'init'],
            cwd='/opt/airflow',
            capture_output=True,
            text=True,
            env=env
        )
        if result.returncode != 0:
            logger.warning(f"DVC init warning: {result.stderr}")
    else:
        # If DVC was initialized with --no-scm, we need to update the config
        dvc_config_path = '/opt/airflow/.dvc/config'
        if os.path.exists(dvc_config_path):
            try:
                with open(dvc_config_path, 'r') as f:
                    config_content = f.read()
                # If no_scm is True, remove it since we have Git now
                if 'no_scm = True' in config_content:
                    logger.info("Updating DVC config to use Git...")
                    config_content = config_content.replace('no_scm = True', '')
                    # Clean up empty [core] section if it becomes empty
                    if '[core]' in config_content and not any(line.strip() for line in config_content.split('[core]')[1].split('[')[0].split('\n') if line.strip()):
                        config_content = config_content.replace('[core]\n\n', '').replace('[core]\n    \n', '')
                    with open(dvc_config_path, 'w') as f:
                        f.write(config_content)
            except Exception as e:
                logger.warning(f"Could not update DVC config: {e}")
    
    # CRITICAL: Remove any cache_dir from DVC config if it exists (DVC doesn't support it)
    dvc_config_path = '/opt/airflow/.dvc/config'
    if os.path.exists(dvc_config_path):
        try:
            # First, try using DVC's config command to unset cache_dir
            result = subprocess.run(
                ['dvc', 'config', 'unset', 'core.cache_dir'],
                cwd='/opt/airflow',
                capture_output=True,
                text=True,
                env=env
            )
            if result.returncode == 0:
                logger.info("Successfully removed cache_dir using dvc config unset")
            else:
                # If unset fails, manually clean the config file
                with open(dvc_config_path, 'r') as f:
                    config_content = f.read()
                
                # Check if cache_dir exists in config
                if 'cache_dir' in config_content:
                    logger.warning("Found cache_dir in DVC config, removing it manually...")
                    lines = config_content.split('\n')
                    cleaned_lines = []
                    in_core_section = False
                    
                    for line in lines:
                        if line.strip().startswith('[core]'):
                            in_core_section = True
                            cleaned_lines.append(line)
                        elif line.strip().startswith('[') and not line.strip().startswith('[core]'):
                            in_core_section = False
                            cleaned_lines.append(line)
                        elif in_core_section and 'cache_dir' in line:
                            # Skip this line (cache_dir setting)
                            logger.info(f"Removing line: {line.strip()}")
                            continue
                        else:
                            cleaned_lines.append(line)
                    
                    # Write cleaned config
                    with open(dvc_config_path, 'w') as f:
                        f.write('\n'.join(cleaned_lines))
                    logger.info("Successfully cleaned DVC config file manually")
        except Exception as e:
            logger.warning(f"Could not clean DVC config: {e}")
    
    # Ensure .dvc/tmp directory exists with proper permissions
    dvc_tmp_dir_path = '/opt/airflow/.dvc/tmp'
    
    # Remove symlink if it exists and create as regular directory
    if os.path.exists(dvc_tmp_dir_path):
        try:
            if os.path.islink(dvc_tmp_dir_path):
                os.unlink(dvc_tmp_dir_path)
            elif os.path.isdir(dvc_tmp_dir_path):
                # Directory exists, ensure it's writable
                try:
                    os.chmod(dvc_tmp_dir_path, 0o777)
                except:
                    pass
        except Exception as e:
            logger.warning(f"Could not modify {dvc_tmp_dir_path}: {e}")
    
    # Create as regular directory (not symlink) with proper permissions
    if not os.path.exists(dvc_tmp_dir_path):
        try:
            os.makedirs(dvc_tmp_dir_path, mode=0o777, exist_ok=True)
        except PermissionError:
            # If we can't create, try using subprocess with chmod
            try:
                subprocess.run(['mkdir', '-p', '-m', '777', dvc_tmp_dir_path], check=False, capture_output=True)
            except:
                pass
    
    # Ensure it's writable
    try:
        os.chmod(dvc_tmp_dir_path, 0o777)
    except:
        pass
    
    logger.info(f"Using DVC cache: {dvc_cache_dir}, tmp: {dvc_tmp_dir} (via env), .dvc/tmp: {dvc_tmp_dir_path}")
    
    # Add file to DVC (force update if already tracked)
    logger.info(f"Adding {csv_path} to DVC...")
    
    # Check if file is already tracked by DVC
    dvc_file_exists = os.path.exists(dvc_file)
    
    # Set environment variables for DVC
    env = os.environ.copy()
    env['DVC_CACHE_DIR'] = '/tmp/dvc_cache'
    env['TMPDIR'] = '/tmp/dvc_tmp'
    
    if dvc_file_exists:
        logger.info("File already tracked by DVC, updating...")
        # Use dvc add with --force to update
        result = subprocess.run(
            ['dvc', 'add', '--force', csv_path],
            cwd='/opt/airflow',
            capture_output=True,
            text=True,
            env=env
        )
    else:
        # First time adding
        result = subprocess.run(
            ['dvc', 'add', csv_path],
            cwd='/opt/airflow',
            capture_output=True,
            text=True,
            env=env
        )
    
    if result.returncode != 0:
        logger.error(f"DVC add error: {result.stderr}")
        # Don't fail if it's just a warning about already tracked
        if "already tracked" not in result.stderr.lower():
            raise RuntimeError(f"Failed to add file to DVC: {result.stderr}")
        else:
            logger.info("File already tracked, continuing...")
    
    logger.info("Successfully added/updated file in DVC")
    return "DVC add completed"


def git_commit_task(**context):
    """Step 5: Commit DVC metadata to Git"""
    import subprocess
    
    dvc_file = '/opt/airflow/data/apod_data.csv.dvc'
    
    # Check if .dvc file exists
    if not os.path.exists(dvc_file):
        raise FileNotFoundError(f"DVC metadata file not found: {dvc_file}")
    
    # Configure git if not already configured
    subprocess.run(
        ['git', 'config', '--global', 'user.email', 'airflow@example.com'],
        cwd='/opt/airflow',
        capture_output=True
    )
    subprocess.run(
        ['git', 'config', '--global', 'user.name', 'Airflow'],
        cwd='/opt/airflow',
        capture_output=True
    )
    
    # Check if git repo is initialized
    if not os.path.exists('/opt/airflow/.git'):
        logger.info("Initializing Git repository...")
        result = subprocess.run(
            ['git', 'init'],
            cwd='/opt/airflow',
            capture_output=True,
            text=True
        )
        if result.returncode != 0:
            logger.warning(f"Git init warning: {result.stderr}")
    
    # Add .dvc file
    logger.info(f"Adding {dvc_file} to Git...")
    result = subprocess.run(
        ['git', 'add', dvc_file],
        cwd='/opt/airflow',
        capture_output=True,
        text=True
    )
    
    # Add .dvcignore if it exists
    if os.path.exists('/opt/airflow/.dvcignore'):
        subprocess.run(
            ['git', 'add', '.dvcignore'],
            cwd='/opt/airflow',
            capture_output=True
        )
    
    # Check if there are changes to commit
    result = subprocess.run(
        ['git', 'status', '--porcelain'],
        cwd='/opt/airflow',
        capture_output=True,
        text=True
    )
    
    if result.stdout.strip():
        # Commit
        commit_message = f"Add APOD data via DVC - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        result = subprocess.run(
            ['git', 'commit', '-m', commit_message],
            cwd='/opt/airflow',
            capture_output=True,
            text=True
        )
        if result.returncode == 0:
            logger.info("Successfully committed DVC metadata to Git")
            
            # Try to push to GitHub if remote is configured
            try:
                # Check if remote exists
                remote_check = subprocess.run(
                    ['git', 'remote', 'get-url', 'origin'],
                    cwd='/opt/airflow',
                    capture_output=True,
                    text=True
                )
                
                if remote_check.returncode == 0:
                    remote_url = remote_check.stdout.strip()
                    logger.info(f"GitHub remote found: {remote_url}")
                    
                    # Try to push (may fail if authentication not configured, which is OK)
                    push_result = subprocess.run(
                        ['git', 'push', 'origin', 'main'],
                        cwd='/opt/airflow',
                        capture_output=True,
                        text=True,
                        timeout=30
                    )
                    
                    if push_result.returncode == 0:
                        logger.info("Successfully pushed DVC metadata to GitHub")
                    else:
                        # Try 'master' branch if 'main' fails
                        push_result = subprocess.run(
                            ['git', 'push', 'origin', 'master'],
                            cwd='/opt/airflow',
                            capture_output=True,
                            text=True,
                            timeout=30
                        )
                        if push_result.returncode == 0:
                            logger.info("Successfully pushed DVC metadata to GitHub (master branch)")
                        else:
                            logger.warning(f"Could not push to GitHub (authentication may be required): {push_result.stderr[:200]}")
                            logger.info("Commit completed locally. To push to GitHub, configure authentication or push manually.")
                else:
                    logger.info("No GitHub remote configured. Commit completed locally.")
                    logger.info("To push to GitHub, add remote: git remote add origin <your-repo-url>")
            except Exception as e:
                logger.warning(f"Error checking/pushing to GitHub: {str(e)}")
                logger.info("Commit completed locally. Push to GitHub manually if needed.")
        else:
            logger.warning(f"Git commit warning: {result.stderr}")
    else:
        logger.info("No changes to commit")
    
    return "Git commit completed"


# Define tasks
extract = PythonOperator(
    task_id='extract_data',
    python_callable=extract_task,
    dag=dag,
)

transform = PythonOperator(
    task_id='transform_data',
    python_callable=transform_task,
    dag=dag,
)

load = PythonOperator(
    task_id='load_data',
    python_callable=load_task,
    dag=dag,
)

dvc_add = PythonOperator(
    task_id='dvc_version_control',
    python_callable=dvc_add_task,
    dag=dag,
)

git_commit = PythonOperator(
    task_id='git_commit',
    python_callable=git_commit_task,
    dag=dag,
)

# Define task dependencies
extract >> transform >> load >> dvc_add >> git_commit

