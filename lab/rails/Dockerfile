FROM ruby:3.4
RUN gem install rails -v 8.1.4.1 --no-document && rails new /app --api --minimal --skip-git --skip-bootsnap -d postgresql && cd /app && rm -rf db/migrate test/fixtures
WORKDIR /app
COPY . /app
ENV RAILS_ENV=production SECRET_KEY_BASE=lab RAILS_LOG_LEVEL=warn RAILS_MAX_THREADS=30
