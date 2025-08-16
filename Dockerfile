FROM ruby:3.2-slim

RUN apt-get update && apt-get install -y \
  build-essential \
  libpq-dev \
  && rm -rf /var/lib/apt/lists/*
RUN useradd -m app
WORKDIR /app
ENV BUNDLE_PATH /app/vendor/bundle
COPY config.ru Gemfile Gemfile.lock ./
RUN bundle install --jobs 4 --retry 3 && bundle clean --force
COPY --chown=app:app . .
USER app
EXPOSE 9292

CMD ["bundle", "exec", "falcon", "serve", "--count", "1", "--bind", "http://0.0.0.0:9292", "--config", "config.ru"]
