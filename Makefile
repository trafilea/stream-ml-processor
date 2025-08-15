.PHONY: help install test lint format clean docker-build deploy

help:
	@echo "Available commands:"
	@echo "  install       Install dependencies"
	@echo "  test          Run tests"
	@echo "  lint          Run linting"
	@echo "  format        Format code"
	@echo "  clean         Clean artifacts"
	@echo "  docker-build  Build Docker images"
	@echo "  deploy        Deploy to AWS"

install:
	pip install -r requirements.txt
	pip install -r requirements-dev.txt

test:
	pytest tests/ -v --cov=src --cov-report=term-missing

lint:
	flake8 src/ tests/
	mypy src/
	black --check src/ tests/

format:
	black src/ tests/
	isort src/ tests/

clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	rm -rf .pytest_cache
	rm -rf mlruns
	rm -rf .coverage
	rm -rf htmlcov

docker-build:
	docker build -t $(PROJECT_NAME):latest -f docker/Dockerfile .

deploy:
	@echo "Deploying to environment: $(ENV)"
	cd infrastructure/terraform && terraform apply -var-file=environments/$(ENV).tfvars
