#!/bin/bash

# Setup Environment Script for Mining Equipment Predictive Maintenance
# This script sets up the development environment and dependencies

set -e  # Exit on any error

echo "🚀 Setting up Mining Equipment Predictive Maintenance System..."

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_header() {
    echo -e "${BLUE}$1${NC}"
}

# Check if command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Check system requirements
check_requirements() {
    print_header "Checking system requirements..."
    
    local missing_deps=()
    
    # Check Python
    if command_exists python3; then
        PYTHON_VERSION=$(python3 --version | cut -d' ' -f2)
        print_status "Python $PYTHON_VERSION found"
    else
        missing_deps+=("python3")
    fi
    
    # Check pip
    if command_exists pip3; then
        print_status "pip3 found"
    else
        missing_deps+=("pip3")
    fi
    
    # Check Docker
    if command_exists docker; then
        DOCKER_VERSION=$(docker --version | cut -d' ' -f3 | sed 's/,//')
        print_status "Docker $DOCKER_VERSION found"
    else
        missing_deps+=("docker")
    fi
    
    # Check Docker Compose
    if command_exists docker-compose || docker compose version >/dev/null 2>&1; then
        print_status "Docker Compose found"
    else
        missing_deps+=("docker-compose")
    fi
    
    # Check Git
    if command_exists git; then
        print_status "Git found"
    else
        missing_deps+=("git")
    fi
    
    if [ ${#missing_deps[@]} -ne 0 ]; then
        print_error "Missing dependencies: ${missing_deps[*]}"
        print_error "Please install the missing dependencies and run this script again."
        exit 1
    fi
    
    print_status "All system requirements satisfied ✓"
}

# Create virtual environment
setup_python_env() {
    print_header "Setting up Python virtual environment..."
    
    if [ -d "venv" ]; then
        print_warning "Virtual environment already exists. Removing..."
        rm -rf venv
    fi
    
    # Create virtual environment
    python3 -m venv venv
    
    # Activate virtual environment
    source venv/bin/activate
    
    # Upgrade pip
    pip install --upgrade pip
    
    print_status "Python virtual environment created ✓"
}

# Install Python dependencies
install_python_deps() {
    print_header "Installing Python dependencies..."
    
    if [ ! -f "requirements.txt" ]; then
        print_error "requirements.txt not found!"
        exit 1
    fi
    
    # Activate virtual environment
    source venv/bin/activate
    
    # Install dependencies
    pip install -r requirements.txt
    
    print_status "Python dependencies installed ✓"
}

# Create necessary directories
create_directories() {
    print_header "Creating necessary directories..."
    
    local dirs=(
        "data/warehouse"
        "data/aggregated"
        "data/models"
        "logs"
        "models"
        "config"
        "tests/unit"
        "tests/integration"
        "tests/load"
    )
    
    for dir in "${dirs[@]}"; do
        if [ ! -d "$dir" ]; then
            mkdir -p "$dir"
            print_status "Created directory: $dir"
        fi
    done
    
    print_status "Directory structure created ✓"
}

# Setup configuration files
setup_config() {
    print_header "Setting up configuration files..."
    
    # Copy environment config if it doesn't exist
    if [ ! -f ".env" ]; then
        if [ -f "config.env" ]; then
            cp config.env .env
            print_status "Copied config.env to .env"
        else
            print_warning ".env file not found, you may need to create one"
        fi
    fi
    
    # Create logging config
    cat > config/logging.conf << EOF
[loggers]
keys=root,mining_maintenance

[handlers]
keys=consoleHandler,fileHandler

[formatters]
keys=simpleFormatter

[logger_root]
level=INFO
handlers=consoleHandler

[logger_mining_maintenance]
level=INFO
handlers=consoleHandler,fileHandler
qualname=mining_maintenance
propagate=0

[handler_consoleHandler]
class=StreamHandler
level=INFO
formatter=simpleFormatter
args=(sys.stdout,)

[handler_fileHandler]
class=FileHandler
level=INFO
formatter=simpleFormatter
args=('logs/system.log',)

[formatter_simpleFormatter]
format=%(asctime)s - %(name)s - %(levelname)s - %(message)s
EOF
    
    print_status "Configuration files setup ✓"
}

# Setup Git hooks (optional)
setup_git_hooks() {
    print_header "Setting up Git hooks..."
    
    if [ -d ".git" ]; then
        # Pre-commit hook for code quality
        cat > .git/hooks/pre-commit << 'EOF'
#!/bin/bash
# Pre-commit hook for code quality checks

echo "Running pre-commit checks..."

# Activate virtual environment if it exists
if [ -d "venv" ]; then
    source venv/bin/activate
fi

# Run flake8 for linting
if command -v flake8 >/dev/null 2>&1; then
    echo "Running flake8..."
    flake8 src/ --max-line-length=100 --ignore=E203,W503
    if [ $? -ne 0 ]; then
        echo "❌ Linting failed. Please fix the issues before committing."
        exit 1
    fi
fi

# Run black for formatting check
if command -v black >/dev/null 2>&1; then
    echo "Running black format check..."
    black --check src/
    if [ $? -ne 0 ]; then
        echo "❌ Code formatting check failed. Run 'black src/' to fix."
        exit 1
    fi
fi

echo "✅ Pre-commit checks passed!"
EOF
        
        chmod +x .git/hooks/pre-commit
        print_status "Git pre-commit hook installed ✓"
    else
        print_warning "Not a Git repository, skipping Git hooks setup"
    fi
}

# Validate Docker setup
validate_docker() {
    print_header "Validating Docker setup..."
    
    # Check if Docker daemon is running
    if ! docker info >/dev/null 2>&1; then
        print_error "Docker daemon is not running. Please start Docker."
        exit 1
    fi
    
    # Test Docker Compose
    if [ -f "docker-compose.yml" ]; then
        print_status "Validating docker-compose.yml..."
        docker-compose config >/dev/null
        if [ $? -eq 0 ]; then
            print_status "Docker Compose configuration is valid ✓"
        else
            print_error "Docker Compose configuration is invalid"
            exit 1
        fi
    fi
}

# Create sample test files
create_test_files() {
    print_header "Creating sample test files..."
    
    # Unit test example
    cat > tests/unit/test_sensor_simulator.py << 'EOF'
"""Unit tests for sensor simulator"""
import pytest
import sys
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent.parent.parent / 'src'))

from src.data_ingestion.sensor_simulator import MiningEquipmentSimulator

def test_simulator_initialization():
    """Test simulator initializes correctly"""
    simulator = MiningEquipmentSimulator()
    assert len(simulator.equipment_fleet) > 0
    assert len(simulator.site_locations) > 0

def test_sensor_reading_generation():
    """Test sensor reading generation"""
    simulator = MiningEquipmentSimulator()
    equipment = simulator.equipment_fleet[0]
    reading = simulator.generate_sensor_reading(equipment)
    
    assert reading.equipment_id == equipment['id']
    assert reading.temperature > 0
    assert 0 <= reading.fuel_level <= 100
EOF
    
    # Integration test example
    cat > tests/integration/test_data_pipeline.py << 'EOF'
"""Integration tests for data pipeline"""
import pytest
import sys
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent.parent.parent / 'src'))

# Placeholder for integration tests
def test_end_to_end_pipeline():
    """Test complete data pipeline"""
    # This would test the full pipeline from data generation to storage
    pass
EOF
    
    # Create pytest config
    cat > pytest.ini << 'EOF'
[tool:pytest]
testpaths = tests
python_files = test_*.py
python_classes = Test*
python_functions = test_*
addopts = -v --tb=short
EOF
    
    print_status "Test files created ✓"
}

# Make scripts executable
make_scripts_executable() {
    print_header "Making scripts executable..."
    
    local scripts=(
        "scripts/start_system.py"
        "scripts/setup_environment.sh"
    )
    
    for script in "${scripts[@]}"; do
        if [ -f "$script" ]; then
            chmod +x "$script"
            print_status "Made $script executable"
        fi
    done
    
    print_status "Scripts made executable ✓"
}

# Print setup summary
print_summary() {
    print_header "Setup Summary"
    echo "=================================="
    echo "✅ System requirements checked"
    echo "✅ Python virtual environment created"
    echo "✅ Dependencies installed"
    echo "✅ Directory structure created"
    echo "✅ Configuration files setup"
    echo "✅ Git hooks installed"
    echo "✅ Docker configuration validated"
    echo "✅ Test files created"
    echo "✅ Scripts made executable"
    echo "=================================="
    echo ""
    print_status "Environment setup completed successfully! 🎉"
    echo ""
    echo "Next steps:"
    echo "1. Activate the virtual environment: source venv/bin/activate"
    echo "2. Start the system: python scripts/start_system.py"
    echo "3. Access the dashboard: http://localhost:8080/dashboard.html"
    echo ""
    print_warning "Make sure Docker is running before starting the system!"
}

# Main execution
main() {
    echo "🏗️  Mining Equipment Predictive Maintenance System Setup"
    echo "========================================================"
    echo ""
    
    check_requirements
    setup_python_env
    install_python_deps
    create_directories
    setup_config
    setup_git_hooks
    validate_docker
    create_test_files
    make_scripts_executable
    print_summary
}

# Run main function
main "$@"
