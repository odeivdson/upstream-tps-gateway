FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Gateway.Domain/Gateway.Domain.csproj Gateway.Domain/
COPY Gateway.Application/Gateway.Application.csproj Gateway.Application/
COPY Gateway.Infrastructure/Gateway.Infrastructure.csproj Gateway.Infrastructure/
COPY Gateway.Api/Gateway.Api.csproj Gateway.Api/
RUN dotnet restore Gateway.Api/Gateway.Api.csproj

COPY . .
RUN dotnet publish Gateway.Api/Gateway.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/publish .
USER app
EXPOSE 8080
ENTRYPOINT ["dotnet", "Gateway.Api.dll"]
