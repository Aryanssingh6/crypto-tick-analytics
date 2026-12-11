
.RECIPEPREFIX := >

.PHONY: setup validate pull up down status logs

setup:
> test -f .env || cp .env.example .env
> chmod 775 airflow/logs
> @echo "Project setup completed."

validate:
> docker compose config --quiet
> @echo "Docker Compose configuration is valid."

pull:
> docker compose pull

up:
> docker compose up -d

down:
> docker compose down

status:
> docker compose ps -a

logs:
> docker compose logs -f --tail=100
