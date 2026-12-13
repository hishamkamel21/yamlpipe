import logging
import os
import sys
import yaml
from typing import Optional

_LOG_FILE_PATH: Optional[str] = None


def _resolve_project_root(explicit_project_dir: Optional[str] = None) -> str:
    """
    Dynamically locates the active project directory root containing project.yml.
    
    Order of Resolution:
    1. Explicit directory argument (if project.yml exists there).
    2. Current working directory and parent folders upward.
    3. Immediate subdirectories of CWD (if CWD itself is not inside a project).
    4. Fallback to CWD.
    """
    cwd = os.path.abspath(os.getcwd())

    # 1. Explicit directory argument
    if explicit_project_dir:
        resolved_path = (
            explicit_project_dir
            if os.path.isabs(explicit_project_dir)
            else os.path.abspath(os.path.join(cwd, explicit_project_dir))
        )
        if os.path.exists(os.path.join(resolved_path, "pipe_project.json")):
            return resolved_path
        if os.path.exists(resolved_path):
            return resolved_path

    # 2. Search CWD and upward in directory hierarchy
    current_dir = cwd
    while True:
        candidate_config = os.path.join(current_dir, "pipe_project.json")
        if os.path.exists(candidate_config):
            return current_dir

        parent_dir = os.path.dirname(current_dir)
        if parent_dir == current_dir:  # Filesystem root reached
            break
        current_dir = parent_dir

    # 3. Search immediate subdirectories inside CWD if CWD is a workspace container
    try:
        subdirs = [
            os.path.join(cwd, d)
            for d in os.listdir(cwd)
            if os.path.isdir(os.path.join(cwd, d)) and not d.startswith((".", "_"))
        ]
        projects_found = [
            d for d in subdirs if os.path.exists(os.path.join(d, "pipe_project.json"))
        ]

        if len(projects_found) == 1:
            return projects_found[0]
        elif len(projects_found) > 1:
            # If multiple projects exist, return the first or log notice
            return projects_found[0]
    except Exception:
        pass

    # 4. Fallback to CWD
    return cwd


def find_project_root(explicit_project_dir: Optional[str] = None) -> str:
    """
    Resolves the active project root and makes sure pipe.log is written inside it.

    - If the user passed an explicit project dir, pipe.log is always attached there.
    - If no dir was passed, the already-attached project log is kept (so the log
      never jumps to another folder); otherwise it is attached to the resolved
      project root, only when that root is a real project (has pipe_project.json).
    """
    root = _resolve_project_root(explicit_project_dir)
    try:
        is_project = os.path.exists(os.path.join(root, "pipe_project.json"))
        if explicit_project_dir:
            if os.path.isdir(root):
                attach_file_logger(root)
        elif is_project and _LOG_FILE_PATH is None:
            attach_file_logger(root)
    except Exception:
        pass  # logging must never break the pipeline
    return root


def attach_file_logger(target_dir: Optional[str] = None) -> str:
    """
    Explicitly attaches a FileHandler pointing to pipe.log inside the target project directory.
    """
    global _LOG_FILE_PATH

    project_root = _resolve_project_root(target_dir)
    os.makedirs(project_root, exist_ok=True)
    log_file_path = os.path.join(project_root, "pipe.log")

    if _LOG_FILE_PATH == log_file_path:
        return log_file_path

    root_logger = logging.getLogger()

    # Remove existing FileHandlers
    for handler in list(root_logger.handlers):
        if isinstance(handler, logging.FileHandler):
            root_logger.removeHandler(handler)
            handler.close()

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    file_handler = logging.FileHandler(log_file_path, mode="a", encoding="utf-8")
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.INFO)
    root_logger.addHandler(file_handler)

    _LOG_FILE_PATH = log_file_path
    return log_file_path


def _setup_console_logger() -> None:
    """Configures console output on module import without creating log files."""
    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)

    if not root_logger.handlers:
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(formatter)
        console_handler.setLevel(logging.INFO)
        root_logger.addHandler(console_handler)


# Setup console output on import
_setup_console_logger()


def get_logger(name: str) -> logging.Logger:
    """Returns a logger instance connected to root handlers."""
    return logging.getLogger(name)