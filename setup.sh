#!/bin/bash
set -e

# ==========================================
# DETECCIÓN DE SISTEMA OPERATIVO
# ==========================================
detect_os() {
    if [[ "$OSTYPE" == "msys" ]] || [[ "$OSTYPE" == "cygwin" ]] || [[ "$OSTYPE" == "win32" ]]; then
        echo "windows"
    elif [[ "$OSTYPE" == "darwin"* ]]; then
        echo "mac"
    elif [[ -f /etc/os-release ]]; then
        source /etc/os-release
        echo "$ID"
    else
        echo "unknown"
    fi
}

OS=$(detect_os)
echo "=== Setup ETL Project Airflow ==="
echo "Sistema detectado: $OS"

# ==========================================
# INSTALACIÓN DE DOCKER POR OS
# ==========================================
install_docker() {
    case "$OS" in
        windows)
            echo "En Windows, Docker Desktop debe instalarse manualmente."
            echo "Descarga: https://www.docker.com/products/docker-desktop/"
            echo "Asegúrate de habilitar WSL2 durante la instalación."
            read -p "¿Ya tienes Docker Desktop instalado y corriendo? (s/n): " resp
            if [[ "$resp" != "s" ]]; then
                echo "Instala Docker Desktop y vuelve a ejecutar este script."
                exit 1
            fi
            ;;
        mac)
            if ! command -v brew &> /dev/null; then
                echo "Instalando Homebrew..."
                /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
            fi
            echo "Instalando Docker Desktop via Homebrew..."
            brew install --cask docker
            echo "Abre Docker Desktop manualmente y espera que inicie."
            read -p "¿Docker Desktop está corriendo? (s/n): " resp
            if [[ "$resp" != "s" ]]; then
                exit 1
            fi
            ;;
        ubuntu|debian)
            echo "Instalando Docker en Ubuntu/Debian..."
            curl -fsSL https://get.docker.com | sudo sh
            sudo apt-get install -y docker-compose-plugin
            ;;
        fedora|rhel|centos)
            echo "Instalando Docker en Fedora/RHEL/CentOS..."
            sudo dnf -y install dnf-plugins-core
            sudo dnf config-manager --add-repo https://download.docker.com/linux/fedora/docker-ce.repo
            sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
            sudo systemctl start docker
            sudo systemctl enable docker
            ;;
        arch|manjaro)
            echo "Instalando Docker en Arch/Manjaro..."
            sudo pacman -Sy --noconfirm docker docker-compose
            sudo systemctl start docker
            sudo systemctl enable docker
            ;;
        *)
            echo "OS no reconocido: $OS"
            echo "Instala Docker manualmente: https://docs.docker.com/engine/install/"
            read -p "¿Docker está instalado y corriendo? (s/n): " resp
            if [[ "$resp" != "s" ]]; then exit 1; fi
            ;;
    esac
}

# ==========================================
# VERIFICAR DOCKER
# ==========================================
if ! command -v docker &> /dev/null; then
    echo "Docker no encontrado. Instalando..."
    install_docker
else
    echo "Docker encontrado: $(docker --version)"
fi

if ! docker compose version &> /dev/null; then
    echo "Docker Compose plugin no encontrado."
    if [[ "$OS" == "ubuntu" ]] || [[ "$OS" == "debian" ]]; then
        sudo apt-get install -y docker-compose-plugin
    else
        echo "Instala Docker Compose manualmente: https://docs.docker.com/compose/install/"
        exit 1
    fi
fi

# ==========================================
# DIRECTORIOS Y PERMISOS
# ==========================================
mkdir -p covid_pipeline_data
mkdir -p dags

if [ -f "dags/Airflow_ETL_dag" ] && [ ! -f "dags/Airflow_ETL_dag.py" ]; then
    mv dags/Airflow_ETL_dag dags/Airflow_ETL_dag.py
    echo "DAG renombrado a .py"
fi

if [[ "$OS" != "windows" ]]; then
    sudo chown -R 50000:0 covid_pipeline_data
    sudo chmod -R 775 covid_pipeline_data
else
    echo "En Windows los permisos los gestiona Docker Desktop, no se requiere chown."
fi

# ==========================================
# MOVER DOCKER A /home (solo Linux)
# ==========================================
if [[ "$OS" != "windows" ]] && [[ "$OS" != "mac" ]]; then
    DOCKER_ROOT=$(docker info 2>/dev/null | grep "Docker Root Dir" | awk '{print $4}')
    if [[ "$DOCKER_ROOT" == /var/lib/* ]]; then
        echo "Moviendo Docker a /home/docker-data para liberar espacio en el disco del OS..."
        sudo systemctl stop docker.socket
        sudo systemctl stop docker
        sudo mkdir -p /home/docker-data
        sudo bash -c 'cat > /etc/docker/daemon.json << DAEMON
{
  "data-root": "/home/docker-data"
}
DAEMON'
        sudo rsync -aP /var/lib/docker/ /home/docker-data/
        sudo systemctl start docker
        echo "Docker movido a /home/docker-data"
    else
        echo "Docker ya está en $DOCKER_ROOT, no se mueve."
    fi
fi

# ==========================================
# GRUPO DOCKER (solo Linux)
# ==========================================
if [[ "$OS" != "windows" ]] && [[ "$OS" != "mac" ]]; then
    if ! groups "$USER" | grep -q docker; then
        sudo usermod -aG docker "$USER"
        echo "Usuario agregado al grupo docker."
        echo "IMPORTANTE: Cierra sesión y vuelve a entrar, luego ejecuta './setup.sh' de nuevo."
        exit 0
    fi
fi

# ==========================================
# LEVANTAR SERVICIOS
# ==========================================
docker compose down
docker compose up -d

# ==========================================
# ESPERAR KAFKA Y RESETEAR OFFSET
# ==========================================
echo "Esperando que Kafka levante..."
until docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; do
    echo "  Kafka no está listo, esperando 5s..."
    sleep 5
done
echo "Kafka listo."

docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --group streamlit-dashboard-group \
    --reset-offsets --to-earliest \
    --topic covid_metrics_stream --execute 2>/dev/null || true

echo ""
echo "=== Setup completo ==="
echo "Airflow:   http://localhost:8080  (admin/admin)"
echo "Streamlit: http://localhost:8501"
echo ""
echo "Para ejecutar el pipeline:"
echo "  docker exec -it airflow_webserver airflow dags trigger covid_modular_pipeline"
