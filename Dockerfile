FROM ruby:3.2-slim

RUN apt-get update && apt-get install -y \
  build-essential \
  libpq-dev \
  && rm -rf /var/lib/apt/lists/*
RUN useradd -m app
WORKDIR /app
ENV BUNDLE_PATH /app/vendor/bundle
COPY config.ru Gemfile Gemfile.lock ./
RUN bundle install --jobs 4 --path vendor/bundle
RUN bundle clean --force
COPY . .
RUN chown -R app:app /app
ENV PATH="/app/vendor/bundle/bin:$PATH"
USER app
EXPOSE 9292

CMD ["bundle", "exec", "falcon", "serve", "--count", "1", "--bind", "http://0.0.0.0:9292", "--config", "config.ru"]
