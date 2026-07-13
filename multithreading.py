import asyncio
import csv
import random
import time
from urllib.parse import urljoin

import aiohttp
from bs4 import BeautifulSoup


BASE_URL = "https://havokkmorands.github.io/"
POPULAR_MOVIES_URL = urljoin(BASE_URL, "movie-catalog/")
CSV_FILE = "movies.csv"

MAX_CONCURRENT_REQUESTS = 10
MAX_RETRIES = 3

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}


async def fetch_html(
    session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore,
) -> str | None:
    """
    Faz uma requisição HTTP assíncrona e retorna o HTML da página.
    Implementa limite de concorrência e tentativas automáticas.
    """

    async with semaphore:
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                await asyncio.sleep(random.uniform(0, 0.2))

                async with session.get(url) as response:
                    response.raise_for_status()
                    return await response.text()

            except asyncio.TimeoutError:
                print(
                    f"Timeout em {url}. "
                    f"Tentativa {attempt}/{MAX_RETRIES}"
                )

            except aiohttp.ClientResponseError as error:
                print(
                    f"Erro HTTP {error.status} em {url}. "
                    f"Tentativa {attempt}/{MAX_RETRIES}"
                )

            except aiohttp.ClientError as error:
                print(
                    f"Erro de conexão em {url}: {error}. "
                    f"Tentativa {attempt}/{MAX_RETRIES}"
                )

            if attempt < MAX_RETRIES:
                await asyncio.sleep(2 ** (attempt - 1))

    print(f"Não foi possível acessar: {url}")
    return None


def parse_movie_links(html: str) -> list[str]:
    """
    Analisa o HTML da página principal e retorna os links dos filmes.
    """

    soup = BeautifulSoup(html, "html.parser")

    container = soup.find(
        "section",
        attrs={"data-testid": "movies-list"},
    )

    if container is None:
        print("Container principal não encontrado.")

        with open("debug.html", "w", encoding="utf-8") as file:
            file.write(soup.prettify())

        return []

    movies = container.find_all(
        "article",
        attrs={"data-testid": "movie-item"},
    )

    if not movies:
        print("Lista de filmes não encontrada.")
        return []

    movie_links = []

    for movie in movies:
        link_tag = movie.find(
            "a",
            attrs={"data-testid": "movie-link"},
            href=True,
        )

        if link_tag:
            movie_url = urljoin(BASE_URL, link_tag["href"])
            movie_links.append(movie_url)

    return movie_links


def parse_movie_details(
    html: str,
    movie_url: str,
) -> dict[str, str] | None:
    """
    Analisa o HTML da página de detalhes de um filme.
    """

    soup = BeautifulSoup(html, "html.parser")

    detail_container = soup.find(
        "section",
        attrs={"data-testid": "movie-detail"},
    )

    if detail_container is None:
        print(f"Detalhes do filme não encontrados: {movie_url}")
        return None

    title_tag = detail_container.find(
        attrs={"data-testid": "movie-title"}
    )
    release_tag = detail_container.find(
        attrs={"data-testid": "movie-release"}
    )
    rating_tag = detail_container.find(
        attrs={"data-testid": "movie-rating"}
    )
    synopsis_tag = detail_container.find(
        attrs={"data-testid": "movie-synopsis"}
    )

    title = title_tag.get_text(strip=True) if title_tag else None

    release_date = (
        release_tag
        .get_text(strip=True)
        .replace("Lançamento:", "")
        .strip()
        if release_tag
        else None
    )

    rating = (
        rating_tag
        .get_text(strip=True)
        .replace("Nota:", "")
        .strip()
        if rating_tag
        else None
    )

    synopsis = (
        synopsis_tag
        .get_text(strip=True)
        .replace("Sinopse:", "")
        .strip()
        if synopsis_tag
        else None
    )

    if not all([title, release_date, rating, synopsis]):
        print(f"Dados incompletos para o filme: {movie_url}")
        return None

    return {
        "title": title,
        "release_date": release_date,
        "rating": rating,
        "synopsis": synopsis,
        "url": movie_url,
    }


async def extract_movie_details(
    session: aiohttp.ClientSession,
    movie_url: str,
    semaphore: asyncio.Semaphore,
) -> dict[str, str] | None:
    """
    Baixa e analisa de forma assíncrona a página de um filme.
    """

    html = await fetch_html(
        session=session,
        url=movie_url,
        semaphore=semaphore,
    )

    if html is None:
        return None

    # BeautifulSoup é síncrono. O to_thread evita bloquear
    # o loop assíncrono durante a análise do HTML.
    movie_data = await asyncio.to_thread(
        parse_movie_details,
        html,
        movie_url,
    )

    if movie_data:
        print(
            f"Filme encontrado: {movie_data['title']} | "
            f"Nota: {movie_data['rating']}"
        )

    return movie_data


def save_movies_to_csv(
    movies: list[dict[str, str]],
    filename: str,
) -> None:
    """
    Salva os filmes coletados em um arquivo CSV.
    """

    fieldnames = [
        "title",
        "release_date",
        "rating",
        "synopsis",
        "url",
    ]

    with open(
        filename,
        mode="w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
        )

        writer.writeheader()
        writer.writerows(movies)

    print(f"\nArquivo salvo: {filename}")
    print(f"Quantidade de filmes: {len(movies)}")


async def main() -> None:
    start_time = time.perf_counter()

    timeout = aiohttp.ClientTimeout(total=20)

    connector = aiohttp.TCPConnector(
        limit=MAX_CONCURRENT_REQUESTS
    )

    semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_REQUESTS
    )

    async with aiohttp.ClientSession(
        headers=HEADERS,
        timeout=timeout,
        connector=connector,
    ) as session:
        print(f"Acessando: {POPULAR_MOVIES_URL}")

        main_html = await fetch_html(
            session=session,
            url=POPULAR_MOVIES_URL,
            semaphore=semaphore,
        )

        if main_html is None:
            print("Não foi possível carregar a página principal.")
            return

        movie_links = await asyncio.to_thread(
            parse_movie_links,
            main_html,
        )

        if not movie_links:
            print("Nenhum link de filme foi encontrado.")
            return

        print(f"Links encontrados: {len(movie_links)}")
        print("Coletando detalhes dos filmes...\n")

        tasks = [
            asyncio.create_task(
                extract_movie_details(
                    session=session,
                    movie_url=movie_url,
                    semaphore=semaphore,
                )
            )
            for movie_url in movie_links
        ]

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

    movies = []

    for result in results:
        if isinstance(result, Exception):
            print(f"Erro durante a tarefa: {result}")
            continue

        if result is not None:
            movies.append(result)

    movies.sort(key=lambda movie: movie["title"])

    save_movies_to_csv(
        movies=movies,
        filename=CSV_FILE,
    )

    elapsed_time = time.perf_counter() - start_time

    print(f"Tempo total: {elapsed_time:.2f} segundos")


if __name__ == "__main__":
    asyncio.run(main())